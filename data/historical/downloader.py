"""PHASE 2.3 历史行情下载器、时间区间分页、断点续传、缺失检测与增量补齐。"""

from __future__ import annotations

import fcntl
import hashlib
import os
import sqlite3
import threading
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator

import duckdb
import pyarrow.parquet as pq

from core.time_utils import utc_now
from data.collectors.base import ExchangeRateLimitError
from data.collectors.binance import BinancePublicAdapter
from data.collectors.ingestion import MarketIngestionService
from data.collectors.rate_limiter import SharedWeightRateLimiter, get_shared_rate_limiter
from data.contracts import AvailabilityBasis, DataContractError, TIMEFRAME_SECONDS


_ACTIVE_SCHEDULER_LOCK_GUARD = threading.Lock()
_ACTIVE_SCHEDULER_LOCK_DEPTH: dict[tuple[int, str], int] = {}


def trusted_scheduler_lock_path(store: Any) -> Path:
    """CLOSE-02: 返回部署目录内唯一可信的正式调度锁路径，禁止调用方自由覆盖。"""
    return Path(store.parquet_root).resolve() / "_metadata" / "formal_backfill_scheduler.lock"


class SchedulerAlreadyRunningError(RuntimeError):
    """FINAL-GATE-02: 同一部署环境已存在运行中的正式历史下载调度进程。"""


class FormalSchedulerLock:
    """FINAL-GATE-02 / CLOSE-02: 单一正式历史下载调度进程 OS 级非阻塞互斥锁（flock，支持同线程重入）。"""

    def __init__(self, lock_path: Path) -> None:
        self.lock_path = Path(lock_path).resolve()
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        self._fh: Any | None = None
        self._depth_key: tuple[int, str] | None = None
        self._acquired_os_lock = False

    def __enter__(self) -> "FormalSchedulerLock":
        key = (threading.get_ident(), str(self.lock_path))
        self._depth_key = key
        with _ACTIVE_SCHEDULER_LOCK_GUARD:
            cur = _ACTIVE_SCHEDULER_LOCK_DEPTH.get(key, 0)
            if cur > 0:
                _ACTIVE_SCHEDULER_LOCK_DEPTH[key] = cur + 1
                self._acquired_os_lock = False
                return self

        fh = open(self.lock_path, "a+", encoding="utf-8")
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            fh.close()
            raise SchedulerAlreadyRunningError(
                f"正式历史下载调度锁已被占用 ({self.lock_path})，拒绝启动第二个调度进程"
            ) from exc
        fh.seek(0)
        fh.truncate()
        fh.write(f"pid={os.getpid()}\n")
        fh.flush()
        self._fh = fh
        self._acquired_os_lock = True
        with _ACTIVE_SCHEDULER_LOCK_GUARD:
            _ACTIVE_SCHEDULER_LOCK_DEPTH[key] = 1
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if self._depth_key is None:
            return
        with _ACTIVE_SCHEDULER_LOCK_GUARD:
            cur = _ACTIVE_SCHEDULER_LOCK_DEPTH.get(self._depth_key, 0)
            if cur > 1:
                _ACTIVE_SCHEDULER_LOCK_DEPTH[self._depth_key] = cur - 1
                return
            _ACTIVE_SCHEDULER_LOCK_DEPTH.pop(self._depth_key, None)
        if self._acquired_os_lock and self._fh is not None:
            try:
                fcntl.flock(self._fh.fileno(), fcntl.LOCK_UN)
            finally:
                self._fh.close()
                self._fh = None
                self._acquired_os_lock = False


def run_formal_backfill_job(
    downloader: "HistoricalBackfillDownloader",
    *,
    job_id: str | None = None,
    lock_path: Path | None = None,
    **run_kwargs: Any,
) -> dict[str, Any]:
    """FINAL-GATE-02 / CLOSE-02: 正式历史下载调度进程唯一运行入口（禁止覆盖可信锁路径）。"""
    effective_lock = trusted_scheduler_lock_path(downloader.ingestion.store)
    if lock_path is not None and Path(lock_path).resolve() != effective_lock:
        raise SchedulerAlreadyRunningError(
            f"CLOSE-02: 禁止覆盖正式调度锁路径 ({lock_path})，必须使用统一可信锁路径 ({effective_lock})"
        )
    with FormalSchedulerLock(effective_lock):
        if job_id is not None:
            return downloader.resume_job(job_id)
        return downloader.run_backfill(**run_kwargs)


class BackfillCheckpointStore:
    """历史回补任务状态、断点游标与缺失审计持久化存储（SQLite WAL）。"""

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock_dir = self.db_path.parent / "job_locks"
        self._lock_dir.mkdir(parents=True, exist_ok=True)
        self._job_locks_guard = threading.Lock()
        self._job_locks: dict[str, threading.RLock] = {}
        self._lock_depth: dict[tuple[int, str], int] = {}
        self._init_schema()

    @contextmanager
    def job_lock(self, job_id: str) -> Iterator[None]:
        """R2-P1-01: 跨实例、跨进程的任务恢复互斥锁。"""
        with self._job_locks_guard:
            lk = self._job_locks.setdefault(job_id, threading.RLock())
        lock_file = self._lock_dir / f"{job_id}.lock"
        tid = threading.get_ident()
        depth_key = (tid, job_id)
        with lk:
            cur_depth = self._lock_depth.get(depth_key, 0)
            self._lock_depth[depth_key] = cur_depth + 1
            if cur_depth == 0:
                with open(lock_file, "a+", encoding="utf-8") as fh:
                    fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
                    try:
                        yield
                    finally:
                        fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
                        self._lock_depth.pop(depth_key, None)
            else:
                try:
                    yield
                finally:
                    self._lock_depth[depth_key] = cur_depth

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
                    availability_basis TEXT NOT NULL,
                    latency_model_version TEXT,
                    estimated_latency_seconds REAL,
                    page_limit INTEGER NOT NULL DEFAULT 500,
                    error_message TEXT,
                    attempt_inserted_rows INTEGER NOT NULL DEFAULT 0,
                    duplicate_hit_rows INTEGER NOT NULL DEFAULT 0,
                    pre_existing_events INTEGER,
                    job_committed_rows INTEGER,
                    archive_unique_events INTEGER,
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
            cols = {r[1] for r in con.execute("PRAGMA table_info(backfill_jobs)").fetchall()}
            if "availability_basis" not in cols:
                con.execute("ALTER TABLE backfill_jobs ADD COLUMN availability_basis TEXT NOT NULL DEFAULT 'UNVERIFIED_FINAL_ONLY'")
            if "latency_model_version" not in cols:
                con.execute("ALTER TABLE backfill_jobs ADD COLUMN latency_model_version TEXT")
            if "estimated_latency_seconds" not in cols:
                con.execute("ALTER TABLE backfill_jobs ADD COLUMN estimated_latency_seconds REAL")
            if "page_limit" not in cols:
                con.execute("ALTER TABLE backfill_jobs ADD COLUMN page_limit INTEGER NOT NULL DEFAULT 500")
            if "attempt_inserted_rows" not in cols:
                con.execute("ALTER TABLE backfill_jobs ADD COLUMN attempt_inserted_rows INTEGER NOT NULL DEFAULT 0")
            if "duplicate_hit_rows" not in cols:
                con.execute("ALTER TABLE backfill_jobs ADD COLUMN duplicate_hit_rows INTEGER NOT NULL DEFAULT 0")
            if "pre_existing_events" not in cols:
                con.execute("ALTER TABLE backfill_jobs ADD COLUMN pre_existing_events INTEGER")
            if "job_committed_rows" not in cols:
                con.execute("ALTER TABLE backfill_jobs ADD COLUMN job_committed_rows INTEGER")
            if "archive_unique_events" not in cols:
                con.execute("ALTER TABLE backfill_jobs ADD COLUMN archive_unique_events INTEGER")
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
        availability_basis: str = AvailabilityBasis.UNVERIFIED_FINAL_ONLY.value,
        latency_model_version: str | None = None,
        estimated_latency_seconds: float | None = None,
        page_limit: int = 500,
        pre_existing_events: int | None = None,
    ) -> str:
        job_id = f"bf_{uuid.uuid4().hex[:12]}"
        now_iso = utc_now().isoformat()
        con = self._connect()
        try:
            con.execute(
                """
                INSERT INTO backfill_jobs
                (job_id, exchange, market_type, symbol, data_type, timeframe,
                 start_time, end_time, cursor_time, status, pages_fetched, rows_written,
                 availability_basis, latency_model_version, estimated_latency_seconds, page_limit,
                 error_message, attempt_inserted_rows, duplicate_hit_rows,
                 pre_existing_events, job_committed_rows, archive_unique_events, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', 0, 0, ?, ?, ?, ?, NULL, 0, 0, ?, NULL, NULL, ?)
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
                    availability_basis,
                    latency_model_version,
                    estimated_latency_seconds,
                    page_limit,
                    pre_existing_events,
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
                       start_time, end_time, cursor_time, status, pages_fetched, rows_written,
                       availability_basis, latency_model_version, estimated_latency_seconds, page_limit,
                       error_message, attempt_inserted_rows, duplicate_hit_rows,
                       pre_existing_events, job_committed_rows, archive_unique_events, updated_at
                FROM backfill_jobs WHERE job_id = ?
                """,
                [job_id],
            ).fetchone()
            if not r:
                return None
            job_committed = int(r[20]) if r[20] is not None else "UNKNOWN"
            archive_unique = int(r[21]) if r[21] is not None else "UNKNOWN"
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
                "download_status": r[9],
                "pages_fetched": int(r[10]),
                "rows_written": int(r[11]),
                "attempt_inserted_rows": int(r[17]),
                "duplicate_hit_rows": int(r[18]),
                "pre_existing_events": int(r[19]) if r[19] is not None else None,
                "job_committed_rows": job_committed,
                "archive_unique_events": archive_unique,
                "logical_committed_rows": job_committed if job_committed != "UNKNOWN" else int(r[11]),
                "availability_basis": r[12],
                "latency_model_version": r[13],
                "estimated_latency_seconds": r[14],
                "page_limit": int(r[15]),
                "error_message": r[16],
                "updated_at": datetime.fromisoformat(r[22]).astimezone(timezone.utc),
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
        attempt_inserted_rows: int | None = None,
        duplicate_hit_rows: int | None = None,
        job_committed_rows: int | None = None,
        mark_job_committed_unknown: bool = False,
        archive_unique_events: int | None = None,
        error_message: str | None = None,
    ) -> None:
        con = self._connect()
        try:
            # R2-P1-01 / FINAL-P1: 原子 CAS 保护已完成任务不被旧 Worker 覆盖，并持久化完整统计口径
            sets = [
                "cursor_time = ?",
                "status = ?",
                "pages_fetched = ?",
                "rows_written = ?",
                "error_message = ?",
                "updated_at = ?",
            ]
            params: list[Any] = [
                cursor_time.astimezone(timezone.utc).isoformat(),
                status,
                pages_fetched,
                rows_written,
                error_message,
                utc_now().isoformat(),
            ]
            if attempt_inserted_rows is not None:
                sets.append("attempt_inserted_rows = ?")
                params.append(int(attempt_inserted_rows))
            if duplicate_hit_rows is not None:
                sets.append("duplicate_hit_rows = ?")
                params.append(int(duplicate_hit_rows))
            if mark_job_committed_unknown:
                sets.append("job_committed_rows = NULL")
            elif job_committed_rows is not None:
                sets.append("job_committed_rows = ?")
                params.append(int(job_committed_rows))
            if archive_unique_events is not None:
                sets.append("archive_unique_events = ?")
                params.append(int(archive_unique_events))
            params.extend([job_id, cursor_time.astimezone(timezone.utc).isoformat()])
            con.execute(
                f"UPDATE backfill_jobs SET {', '.join(sets)} WHERE job_id = ? AND status != 'COMPLETED' AND cursor_time <= ?",
                params,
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

    def list_gaps(self, partition_key: str) -> list[dict[str, Any]]:
        con = self._connect()
        try:
            rows = con.execute(
                """
                SELECT gap_id, gap_start, gap_end, status, detected_at, resolved_at
                FROM gap_audit_logs WHERE partition_key = ?
                ORDER BY gap_start ASC
                """,
                [partition_key],
            ).fetchall()
            return [
                {
                    "gap_id": r[0],
                    "gap_start": datetime.fromisoformat(r[1]).astimezone(timezone.utc),
                    "gap_end": datetime.fromisoformat(r[2]).astimezone(timezone.utc),
                    "status": r[3],
                    "detected_at": r[4],
                    "resolved_at": r[5],
                }
                for r in rows
            ]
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
        shared_rate_limiter: SharedWeightRateLimiter | None = None,
    ) -> None:
        self.adapter = adapter
        if self.adapter._rate_limiter is None:
            self.adapter._rate_limiter = shared_rate_limiter or get_shared_rate_limiter(
                self.adapter.exchange_name,
                clock_fn=self.adapter._clock_fn,
                sleep_fn=self.adapter._sleep_fn,
            )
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

    def _validate_job_semantics(
        self,
        *,
        data_type: str,
        timeframe: str,
        start_time: datetime,
        end_time: datetime,
        cursor_time: datetime | None = None,
    ) -> int:
        """R3-P1-02: 新建与恢复任务统一执行语义边界校验。"""
        dtype_norm = data_type.strip().lower()
        if dtype_norm != "ohlcv":
            raise DataContractError(
                f"R3-P1-02 限制：当前阶段正式历史批量下载仅限制为 ohlcv（拒绝 {dtype_norm!r}）"
            )
        tf_sec = TIMEFRAME_SECONDS.get(timeframe)
        if tf_sec is None:
            raise DataContractError(f"历史回补不支持的周期: {timeframe!r}")
        for label, dt in (("start_time", start_time), ("end_time", end_time)):
            if int(dt.timestamp()) % tf_sec != 0 or dt.microsecond != 0:
                raise DataContractError(
                    f"{label} ({dt.isoformat()}) 未对齐周期 {timeframe} 边界"
                )
        if cursor_time is not None:
            if int(cursor_time.timestamp()) % tf_sec != 0 or cursor_time.microsecond != 0:
                raise DataContractError(
                    f"cursor_time ({cursor_time.isoformat()}) 未对齐周期 {timeframe} 边界"
                )
            if not (start_time <= cursor_time <= end_time):
                raise DataContractError(
                    f"cursor_time ({cursor_time.isoformat()}) 越出任务区间 [{start_time.isoformat()}, {end_time.isoformat()}]"
                )
        return tf_sec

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
        self._validate_job_semantics(
            data_type=data_type, timeframe=timeframe, start_time=s_utc, end_time=e_utc
        )
        if (e_utc - s_utc) > timedelta(days=self.max_span_days_per_job):
            raise DataContractError(
                f"单次历史下载跨度 {(e_utc - s_utc).days} 天超过上限 {self.max_span_days_per_job} 天，请分段下载"
            )
        # CLOSE-02: 直接调用 run_backfill 也必须持有部署级正式调度进程锁，严禁绕过调度限制发起 HTTP
        with FormalSchedulerLock(trusted_scheduler_lock_path(self.ingestion.store)):
            return self._run_backfill_locked(
                market_type=market_type,
                symbol=symbol,
                data_type=data_type,
                timeframe=timeframe,
                s_utc=s_utc,
                e_utc=e_utc,
                latency_model_version=latency_model_version,
                estimated_latency_seconds=estimated_latency_seconds,
            )

    def _run_backfill_locked(
        self,
        *,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
        s_utc: datetime,
        e_utc: datetime,
        latency_model_version: str | None = None,
        estimated_latency_seconds: float | None = None,
    ) -> dict[str, Any]:
        basis = (
            AvailabilityBasis.ESTIMATED_CONSERVATIVE_MODEL.value
            if latency_model_version is not None and estimated_latency_seconds is not None
            else AvailabilityBasis.UNVERIFIED_FINAL_ONLY.value
        )
        mtype_norm = market_type.strip().lower()
        sym_norm = symbol.upper()
        dtype_norm = data_type.strip().lower()
        pre_existing = 0
        try:
            committed_files = self.ingestion.store._committed_parquet_files(
                exchange=self.adapter.exchange_name, market_type=mtype_norm,
                symbol=sym_norm, data_type=dtype_norm, timeframe=timeframe,
            )
            if committed_files:
                con = duckdb.connect(str(self.ingestion.store.duckdb_path))
                try:
                    con.execute("SET TimeZone='UTC'")
                    c_row = con.execute(
                        "SELECT COUNT(DISTINCT event_time) FROM read_parquet(?) WHERE is_final = TRUE AND event_time >= ? AND event_time < ?",
                        [committed_files, s_utc, e_utc],
                    ).fetchone()
                    pre_existing = int(c_row[0] or 0) if c_row else 0
                finally:
                    con.close()
        except DataContractError:
            pre_existing = None  # type: ignore[assignment]
        job_id = self.checkpoint_store.create_job(
            exchange=self.adapter.exchange_name,
            market_type=mtype_norm,
            symbol=sym_norm,
            data_type=dtype_norm,
            timeframe=timeframe,
            start_time=s_utc,
            end_time=e_utc,
            availability_basis=basis,
            latency_model_version=latency_model_version,
            estimated_latency_seconds=estimated_latency_seconds,
            page_limit=self.page_limit,
            pre_existing_events=pre_existing,
        )
        return self.resume_job(job_id)

    def resume_job(
        self,
        job_id: str,
        *,
        latency_model_version: str | None = None,
        estimated_latency_seconds: float | None = None,
    ) -> dict[str, Any]:
        # CLOSE-02: 直接调用 resume_job 也必须持有部署级正式调度进程锁，防止不同 job_id 在多进程并发绕过共享预算
        with FormalSchedulerLock(trusted_scheduler_lock_path(self.ingestion.store)):
            return self._resume_job_locked(
                job_id,
                latency_model_version=latency_model_version,
                estimated_latency_seconds=estimated_latency_seconds,
            )

    def _resume_job_locked(
        self,
        job_id: str,
        *,
        latency_model_version: str | None = None,
        estimated_latency_seconds: float | None = None,
    ) -> dict[str, Any]:
        with self.checkpoint_store.job_lock(job_id):
            job = self.checkpoint_store.get_job(job_id)
            if job is None:
                raise DataContractError(f"未找到回补任务: {job_id}")
            if job["status"] == "COMPLETED":
                return job

            # P1-01: 恢复时严禁静默修改已持久化的数据可信模式与模型参数
            persisted_lat_ver = job["latency_model_version"]
            persisted_lat_sec = job["estimated_latency_seconds"]
            if (latency_model_version is not None and latency_model_version != persisted_lat_ver) or (
                estimated_latency_seconds is not None and estimated_latency_seconds != persisted_lat_sec
            ):
                raise DataContractError("任务恢复禁止修改已持久化的数据可信模式或延迟模型参数")

            cursor = job["cursor_time"]
            start_time = job["start_time"]
            end_time = job["end_time"]
            pages_fetched = job["pages_fetched"]
            rows_written = job["rows_written"]
            dtype = job["data_type"]
            tf = job["timeframe"]
            mtype = job["market_type"]
            sym = job["symbol"]
            eff_limit = job["page_limit"]
            tf_sec = self._validate_job_semantics(
                data_type=dtype, timeframe=tf,
                start_time=start_time, end_time=end_time, cursor_time=cursor,
            )
            step_delta = timedelta(seconds=tf_sec)
            attempt_inserted_rows = 0
            duplicate_hit_rows = 0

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
                            limit=eff_limit,
                            observation_mode="historical_backfill",
                            latency_model_version=persisted_lat_ver,
                            estimated_latency_seconds=persisted_lat_sec,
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
                            limit=eff_limit,
                            funding_interval_hours=interval_h,
                        )
                        valid_rows = [r for r in batch if cursor <= r["event_time"] < end_time]
                    else:
                        raise DataContractError(f"历史回补暂不支持数据类型: {dtype!r}")

                    pages_fetched += 1
                    if not batch:
                        # 真正结束空页
                        cursor = end_time
                        self.checkpoint_store.update_checkpoint(
                            job_id, cursor_time=cursor, status="RUNNING",
                            pages_fetched=pages_fetched, rows_written=rows_written,
                        )
                        break

                    if not valid_rows:
                        # R2-P1-03: 全部返回越界或未完成记录，严禁无审计将游标跳至 end_time
                        raise DataContractError(
                            f"分页异常（全部越界或未完成记录，游标无进展）: cursor={cursor.isoformat()}, received={len(batch)}"
                        )

                    valid_rows.sort(key=lambda r: r["event_time"])
                    res = self.ingestion.ingest_records(
                        exchange=self.adapter.exchange_name,
                        market_type=mtype,
                        symbol=sym,
                        data_type=dtype,
                        timeframe=tf,
                        records=valid_rows,
                    )
                    ins_cnt = int(res.get("inserted_rows", 0))
                    rows_written += ins_cnt
                    attempt_inserted_rows += ins_cnt
                    duplicate_hit_rows += max(len(valid_rows) - ins_cnt, 0)
                    max_ev = valid_rows[-1]["event_time"]
                    if max_ev < cursor:
                        raise DataContractError(
                            f"分页异常（游标倒退或重复老页无进展）: max_ev={max_ev.isoformat()} < cursor={cursor.isoformat()}"
                        )
                    next_cursor = min(max_ev + step_delta, end_time)
                    cursor = next_cursor
                    self.checkpoint_store.update_checkpoint(
                        job_id, cursor_time=cursor, status="RUNNING",
                        pages_fetched=pages_fetched, rows_written=rows_written,
                    )

                # R3-P1-01 / FINAL-P1: 完成时核算并持久化逻辑任务统计口径与归档唯一事件数
                committed_files = self.ingestion.store._committed_parquet_files(
                    exchange=self.adapter.exchange_name, market_type=mtype,
                    symbol=sym, data_type=dtype, timeframe=tf,
                )
                archive_unique = 0
                if committed_files:
                    con = duckdb.connect(str(self.ingestion.store.duckdb_path))
                    try:
                        con.execute("SET TimeZone='UTC'")
                        c_row = con.execute(
                            "SELECT COUNT(DISTINCT event_time) FROM read_parquet(?) WHERE is_final = TRUE AND event_time >= ? AND event_time < ?",
                            [committed_files, start_time, end_time],
                        ).fetchone()
                        archive_unique = int(c_row[0] or 0) if c_row else 0
                    finally:
                        con.close()
                pre_existing_val = job.get("pre_existing_events")
                if pre_existing_val is not None:
                    job_committed_val: int | None = max(archive_unique - int(pre_existing_val), rows_written)
                else:
                    job_committed_val = None

                self.checkpoint_store.update_checkpoint(
                    job_id,
                    cursor_time=cursor,
                    status="COMPLETED",
                    pages_fetched=pages_fetched,
                    rows_written=rows_written,
                    attempt_inserted_rows=attempt_inserted_rows,
                    duplicate_hit_rows=duplicate_hit_rows,
                    job_committed_rows=job_committed_val,
                    archive_unique_events=archive_unique,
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
        committed_files = self.ingestion.store._committed_parquet_files(
            exchange=self.adapter.exchange_name,
            market_type=mtype,
            symbol=sym,
            data_type=data_type,
            timeframe=timeframe,
        )
        present_times: set[datetime] = set()
        if committed_files:
            con = duckdb.connect(str(self.ingestion.store.duckdb_path))
            try:
                con.execute("SET TimeZone='UTC'")
                rows = con.execute(
                    """
                    SELECT DISTINCT event_time FROM read_parquet(?)
                    WHERE is_final = TRUE AND event_time >= ? AND event_time < ?
                    """,
                    [committed_files, s_utc, e_utc],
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
                    g["gap_id"], "BACKFILLED" if not rem else "RETRYABLE"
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
        """P0-02 / BF-13: 校验已提交批次存在性、SHA-256、实际行数，并检出孤儿/临时未提交文件。"""
        mtype = market_type.strip().lower()
        sym = symbol.upper()
        pkey = self.ingestion.store.resource_key(
            self.adapter.exchange_name, mtype, sym, data_type, timeframe
        )
        base_dir = (
            self.ingestion.store.parquet_root
            / self.adapter.exchange_name
            / mtype
            / sym
            / data_type
            / timeframe
        )
        batches = self.ingestion.store.index_store.list_committed_batches(pkey)
        committed_set = {str(Path(b["parquet_path"]).resolve()) for b in batches}

        missing_files: list[str] = []
        corrupted_files: list[str] = []
        orphan_files: list[str] = []
        tmp_files: list[str] = []
        verified_files = 0
        total_rows = 0

        for b in batches:
            fpath = Path(b["parquet_path"])
            if not fpath.exists():
                missing_files.append(str(fpath))
                continue
            try:
                actual_sha = hashlib.sha256(fpath.read_bytes()).hexdigest()
                if actual_sha != b["file_sha256"]:
                    corrupted_files.append(str(fpath))
                    continue
                actual_num_rows = pq.read_metadata(fpath).num_rows
                if actual_num_rows != int(b["row_count"]):
                    corrupted_files.append(str(fpath))
                    continue
                verified_files += 1
                total_rows += actual_num_rows
            except Exception:
                corrupted_files.append(str(fpath))

        if base_dir.exists():
            for pf in sorted(base_dir.glob("*/part_*.parquet")):
                if str(pf.resolve()) not in committed_set:
                    orphan_files.append(str(pf))
            for tf in sorted(base_dir.glob("*/.tmp_part_*.parquet")):
                tmp_files.append(str(tf))

        committed_corrupted = bool(missing_files or corrupted_files)
        has_issue = bool(committed_corrupted or orphan_files or tmp_files)
        if committed_corrupted:
            # FINAL-GATE-01 Case 4: 已提交正式文件发生真实缺失/SHA-256/行数损坏时，
            # 必须将分区持久化锁定为 RECOVERY_REQUIRED 以实际阻断后续正式读写（而非仅返回状态字符串）。
            err_parts = []
            if missing_files:
                err_parts.append(f"missing={len(missing_files)}")
            if corrupted_files:
                err_parts.append(f"corrupted={len(corrupted_files)}")
            self.ingestion.store.index_store.set_partition_state(
                pkey, "RECOVERY_REQUIRED", last_error="verify_archive_integrity: " + ", ".join(err_parts)
            )
        return {
            "partition_key": pkey,
            "verified_batches": verified_files,
            "total_indexed_rows": total_rows,
            "missing_files": missing_files,
            "corrupted_files": corrupted_files,
            "orphan_files": orphan_files,
            "tmp_files": tmp_files,
            "committed_corruption": committed_corrupted,
            "integrity_status": "RECOVERY_REQUIRED" if has_issue else "VERIFIED",
            "integrity_ok": not has_issue,
        }

    def evaluate_partition_coverage(
        self,
        *,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
        start_time: datetime,
        end_time: datetime,
    ) -> dict[str, Any]:
        """P1-03: 独立评估覆盖率、完整性与研究可用资格，严禁仅凭 COMPLETED 宣称可研究。"""
        s_utc, e_utc = self._validate_range(start_time, end_time)
        tf_sec = TIMEFRAME_SECONDS.get(timeframe)
        if tf_sec is None:
            raise DataContractError(f"不支持的周期: {timeframe!r}")
        expected_rows = int((e_utc - s_utc).total_seconds() // tf_sec)

        mtype = market_type.strip().lower()
        sym = symbol.upper()
        pkey = self.ingestion.store.resource_key(
            self.adapter.exchange_name, mtype, sym, data_type, timeframe
        )
        missing = self.detect_gaps(
            market_type=mtype, symbol=sym, data_type=data_type,
            timeframe=timeframe, start_time=s_utc, end_time=e_utc, record_audit=False,
        )
        committed_files = self.ingestion.store._committed_parquet_files(
            exchange=self.adapter.exchange_name, market_type=mtype,
            symbol=sym, data_type=data_type, timeframe=timeframe,
        )
        actual_unique = 0
        observed_live_events = 0
        reconstructed_events = 0
        if committed_files:
            con = duckdb.connect(str(self.ingestion.store.duckdb_path))
            try:
                con.execute("SET TimeZone='UTC'")
                row = con.execute(
                    """
                    SELECT
                        COUNT(DISTINCT event_time),
                        COUNT(DISTINCT CASE WHEN availability_basis = 'OBSERVED_LIVE' THEN event_time END),
                        COUNT(DISTINCT CASE WHEN availability_basis = 'EXCHANGE_HISTORY_RECONSTRUCTED' THEN event_time END)
                    FROM read_parquet(?)
                    WHERE is_final = TRUE AND event_time >= ? AND event_time < ?
                    """,
                    [committed_files, s_utc, e_utc],
                ).fetchone()
                if row:
                    actual_unique = int(row[0] or 0)
                    observed_live_events = int(row[1] or 0)
                    reconstructed_events = int(row[2] or 0)
            finally:
                con.close()

        integrity = self.verify_archive_integrity(
            market_type=mtype, symbol=sym, data_type=data_type, timeframe=timeframe
        )
        unavail = [
            g for g in self.checkpoint_store.list_gaps(pkey)
            if g["status"] in {"RETRYABLE", "CONFIRMED_UNAVAILABLE"} and g["gap_start"] >= s_utc and g["gap_end"] <= e_utc
        ]

        if actual_unique == 0:
            cov_status = "EMPTY"
        elif actual_unique < expected_rows or missing:
            cov_status = "PARTIAL"
        else:
            cov_status = "COMPLETE"

        archive_complete = (
            cov_status == "COMPLETE"
            and integrity["integrity_status"] == "VERIFIED"
            and not missing
        )
        exploratory_eligible = archive_complete and not unavail
        observed_complete = archive_complete and (observed_live_events == expected_rows)
        reconstructed_complete = archive_complete and (reconstructed_events == expected_rows)
        # R3-P1-03: 严禁将两种 PIT 来源并集覆盖率混为一谈；单一严格模式必须自身完整覆盖
        verified_pit_eligible = (
            exploratory_eligible
            and (observed_complete or reconstructed_complete)
        )
        return {
            "partition_key": pkey,
            "expected_rows": expected_rows,
            "actual_unique_events": actual_unique,
            "missing_intervals": missing,
            "unavailable_intervals": unavail,
            "duplicate_events": "NOT_CHECKED",
            "conflicting_events": "NOT_CHECKED",
            "coverage_status": cov_status,
            "integrity_status": integrity["integrity_status"],
            "archive_complete": archive_complete,
            "observed_source_coverage_complete": observed_complete,
            "reconstructed_source_coverage_complete": reconstructed_complete,
            "eligible_for_exploratory_derivation": exploratory_eligible,
            "exploratory_research_eligible": exploratory_eligible,
            "verified_pit_eligible": verified_pit_eligible,
            "research_eligible": verified_pit_eligible,
        }
