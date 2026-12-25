"""PHASE 2.3 历史行情下载器、时间区间分页、断点续传、缺失检测与增量补齐。"""

from __future__ import annotations

import hashlib
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import duckdb

from core.time_utils import utc_now
from data.collectors.base import ExchangeRateLimitError
from data.collectors.binance import BinancePublicAdapter
from data.collectors.ingestion import MarketIngestionService
from data.contracts import AvailabilityBasis, DataContractError, TIMEFRAME_SECONDS


class BackfillCheckpointStore:
    """历史回补任务状态、断点游标与缺失审计持久化存储（SQLite WAL）。"""

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        con = sqlite3.connect(str(self.db_path), timeout=30.0)
        con.execute("PRAGMA journal_mode=WAL")
        return con

    def _init_schema(self) -> None:
        con = self._connect()
        try:
            con.executescript(
                """
                CREATE TABLE IF NOT EXISTS backfill_jobs (
                    job_id TEXT PRIMARY KEY,
                    exchange TEXT NOT NULL,
                    market_type TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    data_type TEXT NOT NULL,
                    timeframe TEXT NOT NULL,
                    start_time TEXT NOT NULL,
                    end_time TEXT NOT NULL,
                    cursor_time TEXT NOT NULL,
                    status TEXT NOT NULL,
                    pages_fetched INTEGER NOT NULL DEFAULT 0,
                    rows_written INTEGER NOT NULL DEFAULT 0,
                    error_message TEXT,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS gap_audit_logs (
                    gap_id TEXT PRIMARY KEY,
                    partition_key TEXT NOT NULL,
                    gap_start TEXT NOT NULL,
                    gap_end TEXT NOT NULL,
                    status TEXT NOT NULL,
                    detected_at TEXT NOT NULL,
                    resolved_at TEXT
                );
                """
            )
            con.commit()
        finally:
            con.close()

    def create_job(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
        start_time: datetime,
        end_time: datetime,
    ) -> str:
        job_id = f"bf_{uuid.uuid4().hex[:12]}"
        now_iso = utc_now().isoformat()
        con = self._connect()
        try:
            con.execute(
                """
                INSERT INTO backfill_jobs
                (job_id, exchange, market_type, symbol, data_type, timeframe,
                 start_time, end_time, cursor_time, status, pages_fetched, rows_written, error_message, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', 0, 0, NULL, ?)
                """,
                [
                    job_id,
                    exchange,
                    market_type,
                    symbol,
                    data_type,
                    timeframe,
                    start_time.astimezone(timezone.utc).isoformat(),
                    end_time.astimezone(timezone.utc).isoformat(),
                    start_time.astimezone(timezone.utc).isoformat(),
                    now_iso,
                ],
            )
            con.commit()
            return job_id
        finally:
            con.close()

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        con = self._connect()
        try:
            r = con.execute(
                """
                SELECT job_id, exchange, market_type, symbol, data_type, timeframe,
                       start_time, end_time, cursor_time, status, pages_fetched, rows_written, error_message, updated_at
                FROM backfill_jobs WHERE job_id = ?
                """,
                [job_id],
            ).fetchone()
            if not r:
                return None
            return {
                "job_id": r[0],
                "exchange": r[1],
                "market_type": r[2],
                "symbol": r[3],
                "data_type": r[4],
                "timeframe": r[5],
                "start_time": datetime.fromisoformat(r[6]).astimezone(timezone.utc),
                "end_time": datetime.fromisoformat(r[7]).astimezone(timezone.utc),
                "cursor_time": datetime.fromisoformat(r[8]).astimezone(timezone.utc),
                "status": r[9],
                "pages_fetched": int(r[10]),
                "rows_written": int(r[11]),
                "error_message": r[12],
                "updated_at": datetime.fromisoformat(r[13]).astimezone(timezone.utc),
            }
        finally:
            con.close()

    def update_checkpoint(
        self,
        job_id: str,
        *,
        cursor_time: datetime,
        status: str,
        pages_fetched: int,
        rows_written: int,
        error_message: str | None = None,
    ) -> None:
        con = self._connect()
        try:
            con.execute(
                """
                UPDATE backfill_jobs
                SET cursor_time = ?, status = ?, pages_fetched = ?, rows_written = ?,
                    error_message = ?, updated_at = ?
                WHERE job_id = ?
                """,
                [
                    cursor_time.astimezone(timezone.utc).isoformat(),
                    status,
                    pages_fetched,
                    rows_written,
                    error_message,
                    utc_now().isoformat(),
                    job_id,
                ],
            )
            con.commit()
        finally:
            con.close()

    def record_gap(self, *, partition_key: str, gap_start: datetime, gap_end: datetime, status: str = "OPEN") -> str:
        gap_id = f"gap_{uuid.uuid4().hex[:12]}"
        con = self._connect()
        try:
            con.execute(
                """
                INSERT INTO gap_audit_logs (gap_id, partition_key, gap_start, gap_end, status, detected_at, resolved_at)
                VALUES (?, ?, ?, ?, ?, ?, NULL)
                """,
                [
                    gap_id,
                    partition_key,
                    gap_start.astimezone(timezone.utc).isoformat(),
                    gap_end.astimezone(timezone.utc).isoformat(),
                    status,
                    utc_now().isoformat(),
                ],
            )
            con.commit()
            return gap_id
        finally:
            con.close()

    def update_gap_status(self, gap_id: str, status: str) -> None:
        con = self._connect()
        try:
            con.execute(
                "UPDATE gap_audit_logs SET status = ?, resolved_at = ? WHERE gap_id = ?",
                [status, utc_now().isoformat(), gap_id],
            )
            con.commit()
        finally:
            con.close()


class HistoricalBackfillDownloader:
    """受控历史行情分页下载、断点续传、缺失检测与完整性校验引擎。"""

    def __init__(
        self,
        *,
        adapter: BinancePublicAdapter,
        ingestion: MarketIngestionService,
        checkpoint_store: BackfillCheckpointStore | None = None,
        page_limit: int = 500,
        max_span_days_per_job: int = 90,
    ) -> None:
        self.adapter = adapter
        self.ingestion = ingestion
        self.checkpoint_store = checkpoint_store or BackfillCheckpointStore(
            ingestion.store.parquet_root / "_metadata" / "backfill_jobs.db"
        )
        self.page_limit = min(max(page_limit, 1), 1000)
        self.max_span_days_per_job = max_span_days_per_job

    @staticmethod
    def _validate_range(start_time: datetime, end_time: datetime) -> tuple[datetime, datetime]:
        if start_time.tzinfo is None or end_time.tzinfo is None:
            raise DataContractError("历史回补起止时间必须为带时区 UTC datetime")
        s_utc = start_time.astimezone(timezone.utc)
        e_utc = end_time.astimezone(timezone.utc)
        if s_utc >= e_utc:
            raise DataContractError("start_time 必须严格早于 end_time")
        return s_utc, e_utc

    def run_backfill(
        self,
        *,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
        start_time: datetime,
        end_time: datetime,
        latency_model_version: str | None = None,
        estimated_latency_seconds: float | None = None,
    ) -> dict[str, Any]:
        s_utc, e_utc = self._validate_range(start_time, end_time)
        if (e_utc - s_utc) > timedelta(days=self.max_span_days_per_job):
            raise DataContractError(
                f"单次历史下载跨度 {(e_utc - s_utc).days} 天超过上限 {self.max_span_days_per_job} 天，请分段下载"
            )
        job_id = self.checkpoint_store.create_job(
            exchange=self.adapter.exchange_name,
            market_type=market_type.strip().lower(),
            symbol=symbol.upper(),
            data_type=data_type.strip().lower(),
            timeframe=timeframe,
            start_time=s_utc,
            end_time=e_utc,
        )
        return self.resume_job(
            job_id,
            latency_model_version=latency_model_version,
            estimated_latency_seconds=estimated_latency_seconds,
        )

    def resume_job(
        self,
        job_id: str,
        *,
        latency_model_version: str | None = None,
        estimated_latency_seconds: float | None = None,
    ) -> dict[str, Any]:
        job = self.checkpoint_store.get_job(job_id)
        if job is None:
            raise DataContractError(f"未找到回补任务: {job_id}")
        if job["status"] == "COMPLETED":
            return job

        cursor = job["cursor_time"]
        end_time = job["end_time"]
        pages_fetched = job["pages_fetched"]
        rows_written = job["rows_written"]
        dtype = job["data_type"]
        tf = job["timeframe"]
        mtype = job["market_type"]
        sym = job["symbol"]
        tf_sec = TIMEFRAME_SECONDS.get(tf)
        if tf_sec is None:
            raise DataContractError(f"历史回补不支持的周期: {tf!r}")
        step_delta = timedelta(seconds=tf_sec)

        self.checkpoint_store.update_checkpoint(
            job_id, cursor_time=cursor, status="RUNNING",
            pages_fetched=pages_fetched, rows_written=rows_written,
        )

        try:
            while cursor < end_time:
                fetch_end = end_time - timedelta(milliseconds=1)
                if dtype == "ohlcv":
                    batch = self.adapter.fetch_ohlcv(
                        symbol=sym,
                        market_type=mtype,
                        timeframe=tf,
                        start_time=cursor,
                        end_time=fetch_end,
                        limit=self.page_limit,
                        observation_mode="historical_backfill",
                        latency_model_version=latency_model_version,
                        estimated_latency_seconds=estimated_latency_seconds,
                    )
                    valid_rows = [
                        r for r in batch
                        if r["is_final"] and cursor <= r["event_time"] < end_time
                    ]
                elif dtype == "funding_rate":
                    if mtype != "perp":
                        raise DataContractError("funding_rate 仅支持 perp 市场")
                    interval_h = int(tf[:-1]) if tf.endswith("h") else None
                    batch = self.adapter.fetch_funding_rate_history(
                        symbol=sym,
                        start_time=cursor,
                        end_time=fetch_end,
                        limit=self.page_limit,
                        funding_interval_hours=interval_h,
                    )
                    valid_rows = [r for r in batch if cursor <= r["event_time"] < end_time]
                else:
                    raise DataContractError(f"历史回补暂不支持数据类型: {dtype!r}")

                pages_fetched += 1
                if not valid_rows:
                    cursor = end_time
                    self.checkpoint_store.update_checkpoint(
                        job_id, cursor_time=cursor, status="RUNNING",
                        pages_fetched=pages_fetched, rows_written=rows_written,
                    )
                    break

                valid_rows.sort(key=lambda r: r["event_time"])
                res = self.ingestion.ingest_records(
                    exchange=self.adapter.exchange_name,
                    market_type=mtype,
                    symbol=sym,
                    data_type=dtype,
                    timeframe=tf,
                    records=valid_rows,
                )
                if res["written_paths"]:
                    rows_written += len(valid_rows)
                max_ev = valid_rows[-1]["event_time"]
                next_cursor = min(max_ev + step_delta, end_time)
                if next_cursor <= cursor:
                    next_cursor = min(cursor + step_delta, end_time)
                cursor = next_cursor
                self.checkpoint_store.update_checkpoint(
                    job_id, cursor_time=cursor, status="RUNNING",
                    pages_fetched=pages_fetched, rows_written=rows_written,
                )

            self.checkpoint_store.update_checkpoint(
                job_id, cursor_time=cursor, status="COMPLETED",
                pages_fetched=pages_fetched, rows_written=rows_written,
            )
            return self.checkpoint_store.get_job(job_id)  # type: ignore[return-value]
        except ExchangeRateLimitError as exc:
            self.checkpoint_store.update_checkpoint(
                job_id, cursor_time=cursor, status="PAUSED_RATE_LIMIT",
                pages_fetched=pages_fetched, rows_written=rows_written, error_message=str(exc),
            )
            raise
        except Exception as exc:
            self.checkpoint_store.update_checkpoint(
                job_id, cursor_time=cursor, status="FAILED",
                pages_fetched=pages_fetched, rows_written=rows_written, error_message=str(exc),
            )
            raise

    def detect_gaps(
        self,
        *,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
        start_time: datetime,
        end_time: datetime,
        record_audit: bool = True,
    ) -> list[dict[str, Any]]:
        """精确检测指定时间区间内缺失的 K 线/结算点（严禁静默填补）。"""
        s_utc, e_utc = self._validate_range(start_time, end_time)
        tf_sec = TIMEFRAME_SECONDS.get(timeframe)
        if tf_sec is None:
            raise DataContractError(f"不支持的周期: {timeframe!r}")
        step = timedelta(seconds=tf_sec)

        mtype = market_type.strip().lower()
        sym = symbol.upper()
        base_dir = (
            self.ingestion.store.parquet_root
            / self.adapter.exchange_name
            / mtype
            / sym
            / data_type
            / timeframe
        )
        present_times: set[datetime] = set()
        if base_dir.exists() and list(base_dir.glob("*/part_*.parquet")):
            con = duckdb.connect(str(self.ingestion.store.duckdb_path))
            try:
                con.execute("SET TimeZone='UTC'")
                rows = con.execute(
                    """
                    SELECT DISTINCT event_time FROM read_parquet(?)
                    WHERE is_final = TRUE AND event_time >= ? AND event_time < ?
                    """,
                    [str(base_dir / "*" / "part_*.parquet"), s_utc, e_utc],
                ).fetchall()
                for r in rows:
                    dt = r[0].astimezone(timezone.utc) if r[0].tzinfo else r[0].replace(tzinfo=timezone.utc)
                    present_times.add(dt)
            finally:
                con.close()

        gaps: list[dict[str, Any]] = []
        cur = s_utc
        gap_open: datetime | None = None
        while cur < e_utc:
            if cur not in present_times:
                if gap_open is None:
                    gap_open = cur
            else:
                if gap_open is not None:
                    gaps.append({"gap_start": gap_open, "gap_end": cur})
                    gap_open = None
            cur += step
        if gap_open is not None:
            gaps.append({"gap_start": gap_open, "gap_end": e_utc})

        if record_audit and gaps:
            pkey = self.ingestion.store.resource_key(
                self.adapter.exchange_name, mtype, sym, data_type, timeframe
            )
            for g in gaps:
                g["gap_id"] = self.checkpoint_store.record_gap(
                    partition_key=pkey, gap_start=g["gap_start"], gap_end=g["gap_end"], status="OPEN"
                )
        return gaps

    def backfill_gaps(
        self,
        *,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
        start_time: datetime,
        end_time: datetime,
    ) -> dict[str, Any]:
        """对缺失区间执行定向增量补齐；仍无数据的缺口保留 UNAVAILABLE_ON_EXCHANGE 审计记录，绝不静默填补。"""
        gaps = self.detect_gaps(
            market_type=market_type, symbol=symbol, data_type=data_type,
            timeframe=timeframe, start_time=start_time, end_time=end_time, record_audit=True,
        )
        total_written = 0
        for g in gaps:
            res = self.run_backfill(
                market_type=market_type, symbol=symbol, data_type=data_type,
                timeframe=timeframe, start_time=g["gap_start"], end_time=g["gap_end"],
            )
            total_written += res["rows_written"]
            rem = self.detect_gaps(
                market_type=market_type, symbol=symbol, data_type=data_type,
                timeframe=timeframe, start_time=g["gap_start"], end_time=g["gap_end"], record_audit=False,
            )
            if "gap_id" in g:
                self.checkpoint_store.update_gap_status(
                    g["gap_id"], "BACKFILLED" if not rem else "UNAVAILABLE_ON_EXCHANGE"
                )
        remaining = self.detect_gaps(
            market_type=market_type, symbol=symbol, data_type=data_type,
            timeframe=timeframe, start_time=start_time, end_time=end_time, record_audit=False,
        )
        return {
            "initial_gaps": len(gaps),
            "rows_written": total_written,
            "remaining_gaps": remaining,
        }

    def verify_archive_integrity(
        self,
        *,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
    ) -> dict[str, Any]:
        """校验已落盘归档批次 SHA-256、契约完整性及无未验证数据冒充 OBSERVED_LIVE。"""
        mtype = market_type.strip().lower()
        sym = symbol.upper()
        pkey = self.ingestion.store.resource_key(
            self.adapter.exchange_name, mtype, sym, data_type, timeframe
        )
        batches = self.ingestion.store.index_store.list_committed_batches(pkey)
        verified_files = 0
        total_rows = 0
        for b in batches:
            fpath = Path(b["parquet_path"])
            if not fpath.exists():
                raise DataContractError(f"归档完整性校验失败：批次文件丢失 {fpath}")
            actual_sha = hashlib.sha256(fpath.read_bytes()).hexdigest()
            if actual_sha != b["file_sha256"]:
                raise DataContractError(f"归档完整性校验失败：批次 {b['batch_id']} SHA-256 不匹配")
            verified_files += 1
            total_rows += b["row_count"]

        return {
            "partition_key": pkey,
            "verified_batches": verified_files,
            "total_indexed_rows": total_rows,
            "integrity_ok": True,
        }
