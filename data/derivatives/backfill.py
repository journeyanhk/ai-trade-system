"""PHASE 2.5 R2-P1-01: 受控历史衍生品回补服务（复用 Checkpoint、FormalSchedulerLock 与 MarketIngestionService）。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

from data.collectors.binance import BinancePublicAdapter
from data.collectors.ingestion import MarketIngestionService
from data.contracts import AvailabilityBasis, DataContractError
from data.historical.downloader import (
    BackfillCheckpointStore,
    FormalSchedulerLock,
    trusted_scheduler_lock_path,
)


def _require_utc(dt: datetime, field_name: str) -> datetime:
    if not isinstance(dt, datetime) or dt.tzinfo is None or dt.utcoffset() is None:
        raise DataContractError(f"R2-P1-01: {field_name} 必须为带时区 UTC datetime")
    return dt.astimezone(timezone.utc)


class DerivativesBackfillService:
    """受控历史 SETTLED 资金费率回补服务，支持断点续传、跨进程锁与幂等崩溃恢复。"""

    def __init__(
        self,
        *,
        adapter: BinancePublicAdapter,
        ingestion: MarketIngestionService,
        checkpoint_store: BackfillCheckpointStore,
    ) -> None:
        self.adapter = adapter
        self.ingestion = ingestion
        self.checkpoint_store = checkpoint_store

    def run_funding_backfill(
        self,
        *,
        symbol: str,
        start_time: datetime,
        end_time: datetime,
        page_limit: int = 100,
        max_pages: int = 20,
        job_id: str | None = None,
    ) -> dict[str, Any]:
        sym = symbol.strip().upper()
        s_dt = _require_utc(start_time, "start_time")
        e_dt = _require_utc(end_time, "end_time")
        if e_dt <= s_dt:
            raise DataContractError("R2-P1-01: end_time 必须晚于 start_time")
        if page_limit <= 0 or max_pages <= 0:
            raise DataContractError("R2-P1-01: page_limit 与 max_pages 必须为正整数")

        lock_path = trusted_scheduler_lock_path(self.ingestion.store)
        with FormalSchedulerLock(lock_path):
            if job_id is None:
                job_id = self.checkpoint_store.create_job(
                    exchange=self.adapter.exchange_name,
                    market_type="perp",
                    symbol=sym,
                    data_type="funding_rate",
                    timeframe="unknown",
                    start_time=s_dt,
                    end_time=e_dt,
                    availability_basis=AvailabilityBasis.UNVERIFIED_FINAL_ONLY.value,
                    page_limit=page_limit,
                )
            with self.checkpoint_store.job_lock(job_id):
                job = self.checkpoint_store.get_job(job_id)
                if job is None:
                    raise DataContractError(f"R2-P1-01: 未找到回补任务 {job_id!r}")
                if job["status"] == "COMPLETED":
                    return job

                cursor = job["cursor_time"]
                pages_fetched = int(job["pages_fetched"])
                rows_written = int(job["rows_written"])
                attempt_inserted = int(job["attempt_inserted_rows"])
                duplicate_hits = int(job["duplicate_hit_rows"])
                last_cursor = cursor

                for _ in range(max_pages):
                    if cursor >= e_dt:
                        self.checkpoint_store.update_checkpoint(
                            job_id,
                            cursor_time=e_dt,
                            status="COMPLETED",
                            pages_fetched=pages_fetched,
                            rows_written=rows_written,
                            attempt_inserted_rows=attempt_inserted,
                            duplicate_hit_rows=duplicate_hits,
                            job_committed_rows=rows_written,
                        )
                        return self.checkpoint_store.get_job(job_id) or {}

                    rows = self.adapter.fetch_funding_rate_history(
                        symbol=sym,
                        start_time=cursor,
                        end_time=e_dt,
                        limit=page_limit,
                    )
                    pages_fetched += 1
                    if not rows:
                        self.checkpoint_store.update_checkpoint(
                            job_id,
                            cursor_time=e_dt,
                            status="COMPLETED",
                            pages_fetched=pages_fetched,
                            rows_written=rows_written,
                            attempt_inserted_rows=attempt_inserted,
                            duplicate_hit_rows=duplicate_hits,
                            job_committed_rows=rows_written,
                        )
                        return self.checkpoint_store.get_job(job_id) or {}

                    in_range = [r for r in rows if s_dt <= r["event_time"] <= e_dt]
                    if in_range:
                        by_tf: dict[str, list[dict[str, Any]]] = {}
                        for rec in in_range:
                            by_tf.setdefault(str(rec.get("timeframe") or "unknown"), []).append(rec)
                        for tf_key, tf_recs in by_tf.items():
                            res = self.ingestion.ingest_records(
                                exchange=self.adapter.exchange_name,
                                market_type="perp",
                                symbol=sym,
                                data_type="funding_rate",
                                timeframe=tf_key,
                                records=tf_recs,
                            )
                            inserted = int(res.get("inserted_rows", 0))
                            dups = max(0, len(tf_recs) - inserted)
                            rows_written += inserted
                            attempt_inserted += inserted
                            duplicate_hits += dups

                    max_ts = max(r["event_time"] for r in rows)
                    next_cursor = max_ts + timedelta(milliseconds=1)
                    if next_cursor <= last_cursor:
                        self.checkpoint_store.update_checkpoint(
                            job_id,
                            cursor_time=last_cursor,
                            status="FAILED",
                            pages_fetched=pages_fetched,
                            rows_written=rows_written,
                            attempt_inserted_rows=attempt_inserted,
                            duplicate_hit_rows=duplicate_hits,
                            error_message="PAGINATION_STALLED",
                        )
                        raise DataContractError("R2-P1-01: 历史 Funding 分页游标未前进")

                    last_cursor = next_cursor
                    cursor = next_cursor
                    status = "COMPLETED" if len(rows) < page_limit or cursor >= e_dt else "RUNNING"
                    self.checkpoint_store.update_checkpoint(
                        job_id,
                        cursor_time=min(cursor, e_dt),
                        status=status,
                        pages_fetched=pages_fetched,
                        rows_written=rows_written,
                        attempt_inserted_rows=attempt_inserted,
                        duplicate_hit_rows=duplicate_hits,
                        job_committed_rows=rows_written,
                    )
                    if status == "COMPLETED":
                        return self.checkpoint_store.get_job(job_id) or {}

                self.checkpoint_store.update_checkpoint(
                    job_id,
                    cursor_time=min(cursor, e_dt),
                    status="PAUSED_MAX_PAGES",
                    pages_fetched=pages_fetched,
                    rows_written=rows_written,
                    attempt_inserted_rows=attempt_inserted,
                    duplicate_hit_rows=duplicate_hits,
                    job_committed_rows=rows_written,
                )
                return self.checkpoint_store.get_job(job_id) or {}
