"""PHASE 2.5 R2-P1-01 / R3-P0-05: 受控历史衍生品回补服务（复用 Checkpoint、FormalSchedulerLock 与 MarketIngestionService）。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

from data.collectors.binance import BinancePublicAdapter
from data.collectors.ingestion import MarketIngestionService
from data.collectors.rate_limiter import get_shared_rate_limiter
from data.contracts import AvailabilityBasis, DataContractError
from data.historical.downloader import (
    BackfillCheckpointStore,
    FormalSchedulerLock,
    trusted_scheduler_lock_path,
)

# 官方端点单页最大 limit 上限（Binance USD-M Futures 公开接口）
ENDPOINT_MAX_LIMIT: dict[str, int] = {
    "funding_rate": 1000,
    "open_interest": 500,
    "mark_price": 1500,
    "index_price": 1500,
}


def _require_utc(dt: datetime, field_name: str) -> datetime:
    if not isinstance(dt, datetime) or dt.tzinfo is None or dt.utcoffset() is None:
        raise DataContractError(f"R3-P0-05: {field_name} 必须为带时区 UTC datetime")
    return dt.astimezone(timezone.utc)


def _normalize_page_limit(data_type: str, page_limit: int) -> int:
    if isinstance(page_limit, bool) or not isinstance(page_limit, int) or page_limit <= 0:
        raise DataContractError(f"R3-P0-05: page_limit 必须为严格正整数，收到 {page_limit!r}")
    cap = ENDPOINT_MAX_LIMIT.get(data_type, 1000)
    return min(page_limit, cap)


class DerivativesBackfillService:
    """受控历史衍生品回补服务（支持 Funding/OI/Mark/Index），强制任务身份校验、半开区间、端点上限与跨进程锁。"""

    def __init__(
        self,
        *,
        adapter: BinancePublicAdapter,
        ingestion: MarketIngestionService,
        checkpoint_store: BackfillCheckpointStore,
        schedule_resolver: Any | None = None,
    ) -> None:
        self.adapter = adapter
        self.ingestion = ingestion
        self.checkpoint_store = checkpoint_store
        self.schedule_resolver = schedule_resolver
        # FINAL-P1-01-A: 正式回补任务禁止无共享限频器运行
        if getattr(self.adapter, "_rate_limiter", None) is None:
            self.adapter._rate_limiter = get_shared_rate_limiter(self.adapter.exchange_name)

    def _verify_job_identity(
        self,
        job: dict[str, Any],
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
        start_time: datetime,
        end_time: datetime,
        availability_basis: str,
        effective_limit: int,
    ) -> None:
        checks = (
            ("exchange", str(job["exchange"]).strip().lower(), exchange.strip().lower()),
            ("market_type", str(job["market_type"]).strip().lower(), market_type.strip().lower()),
            ("symbol", str(job["symbol"]).strip().upper(), symbol.strip().upper()),
            ("data_type", str(job["data_type"]).strip().lower(), data_type.strip().lower()),
            ("timeframe", str(job["timeframe"]).strip(), timeframe.strip()),
            ("start_time", job["start_time"].astimezone(timezone.utc), start_time.astimezone(timezone.utc)),
            ("end_time", job["end_time"].astimezone(timezone.utc), end_time.astimezone(timezone.utc)),
            ("availability_basis", str(job["availability_basis"]), availability_basis),
            ("page_limit", int(job["page_limit"]), int(effective_limit)),
        )
        for field_name, expected, actual in checks:
            if expected != actual:
                raise DataContractError(
                    f"R3-P0-05: 恢复任务 {job['job_id']!r} 参数错配 {field_name}: "
                    f"持久化={expected!r} != 传入={actual!r}"
                )

    def resume_job(self, job_id: str, *, max_pages: int = 20) -> dict[str, Any]:
        """R3-P0-05-A: 仅接收 job_id，所有正式任务参数均从持久化数据库读取。"""
        if isinstance(max_pages, bool) or not isinstance(max_pages, int) or max_pages <= 0:
            raise DataContractError("R3-P0-05: max_pages 必须为严格正整数")
        job = self.checkpoint_store.get_job(job_id)
        if job is None:
            raise DataContractError(f"R3-P0-05: 未找到回补任务 {job_id!r}")
        dt = str(job["data_type"]).strip().lower()
        if dt not in ENDPOINT_MAX_LIMIT:
            raise DataContractError(f"R3-P0-05: 不支持作为衍生品回补恢复的数据类型: {dt!r}")
        if job["end_time"] <= job["start_time"]:
            raise DataContractError(f"FINAL-P0-04: 持久化任务 {job_id!r} end_time 必须晚于 start_time")
        _normalize_page_limit(dt, int(job["page_limit"]))
        if str(job["availability_basis"]) not in {b.value for b in AvailabilityBasis}:
            raise DataContractError(
                f"FINAL-P0-04: 持久化任务 {job_id!r} availability_basis 非法: {job['availability_basis']!r}"
            )
        return self._run_backfill_core(
            symbol=str(job["symbol"]),
            data_type=dt,
            timeframe=str(job["timeframe"]),
            start_time=job["start_time"],
            end_time=job["end_time"],
            page_limit=int(job["page_limit"]),
            max_pages=max_pages,
            job_id=job_id,
            availability_basis=str(job["availability_basis"]),
        )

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
        return self._run_backfill_core(
            symbol=symbol,
            data_type="funding_rate",
            timeframe="unknown",
            start_time=start_time,
            end_time=end_time,
            page_limit=page_limit,
            max_pages=max_pages,
            job_id=job_id,
            availability_basis=AvailabilityBasis.UNVERIFIED_FINAL_ONLY.value,
        )

    def run_oi_backfill(
        self,
        *,
        symbol: str,
        period: str = "5m",
        start_time: datetime,
        end_time: datetime,
        page_limit: int = 100,
        max_pages: int = 20,
        job_id: str | None = None,
    ) -> dict[str, Any]:
        return self._run_backfill_core(
            symbol=symbol,
            data_type="open_interest",
            timeframe=period,
            start_time=start_time,
            end_time=end_time,
            page_limit=page_limit,
            max_pages=max_pages,
            job_id=job_id,
            availability_basis=AvailabilityBasis.UNVERIFIED_FINAL_ONLY.value,
        )

    def run_mark_kline_backfill(
        self,
        *,
        symbol: str,
        timeframe: str = "1h",
        start_time: datetime,
        end_time: datetime,
        page_limit: int = 500,
        max_pages: int = 20,
        job_id: str | None = None,
    ) -> dict[str, Any]:
        return self._run_backfill_core(
            symbol=symbol,
            data_type="mark_price",
            timeframe=timeframe,
            start_time=start_time,
            end_time=end_time,
            page_limit=page_limit,
            max_pages=max_pages,
            job_id=job_id,
            availability_basis=AvailabilityBasis.UNVERIFIED_FINAL_ONLY.value,
        )

    def run_index_kline_backfill(
        self,
        *,
        symbol: str,
        timeframe: str = "1h",
        start_time: datetime,
        end_time: datetime,
        page_limit: int = 500,
        max_pages: int = 20,
        job_id: str | None = None,
    ) -> dict[str, Any]:
        return self._run_backfill_core(
            symbol=symbol,
            data_type="index_price",
            timeframe=timeframe,
            start_time=start_time,
            end_time=end_time,
            page_limit=page_limit,
            max_pages=max_pages,
            job_id=job_id,
            availability_basis=AvailabilityBasis.UNVERIFIED_FINAL_ONLY.value,
        )

    def _fetch_page(
        self,
        *,
        data_type: str,
        symbol: str,
        timeframe: str,
        cursor: datetime,
        req_end_inclusive: datetime,
        effective_limit: int,
    ) -> list[dict[str, Any]]:
        if data_type == "funding_rate":
            return self.adapter.fetch_funding_rate_history(
                symbol=symbol,
                start_time=cursor,
                end_time=req_end_inclusive,
                limit=effective_limit,
                schedule_resolver=self.schedule_resolver,
            )
        if data_type == "open_interest":
            return self.adapter.fetch_open_interest_hist(
                symbol=symbol,
                period=timeframe,
                start_time=cursor,
                end_time=req_end_inclusive,
                limit=effective_limit,
            )
        if data_type == "mark_price":
            return self.adapter.fetch_mark_price_klines(
                symbol=symbol,
                timeframe=timeframe,
                start_time=cursor,
                end_time=req_end_inclusive,
                limit=effective_limit,
            )
        if data_type == "index_price":
            return self.adapter.fetch_index_price_klines(
                symbol=symbol,
                timeframe=timeframe,
                start_time=cursor,
                end_time=req_end_inclusive,
                limit=effective_limit,
            )
        raise DataContractError(f"R3-P0-05: 不支持的衍生品数据类型: {data_type!r}")

    def _run_backfill_core(
        self,
        *,
        symbol: str,
        data_type: str,
        timeframe: str,
        start_time: datetime,
        end_time: datetime,
        page_limit: int,
        max_pages: int,
        job_id: str | None,
        availability_basis: str,
    ) -> dict[str, Any]:
        sym = symbol.strip().upper()
        s_dt = _require_utc(start_time, "start_time")
        e_dt = _require_utc(end_time, "end_time")
        if e_dt <= s_dt:
            raise DataContractError("R3-P0-05: end_time 必须晚于 start_time")
        if isinstance(max_pages, bool) or not isinstance(max_pages, int) or max_pages <= 0:
            raise DataContractError("R3-P0-05: max_pages 必须为严格正整数")
        effective_limit = _normalize_page_limit(data_type, page_limit)
        # 交易所 endTime 含端点语义：转换为 e_dt - 1ms 确保半开区间 [start_time, end_time)
        req_end_inclusive = max(s_dt, e_dt - timedelta(milliseconds=1))

        lock_path = trusted_scheduler_lock_path(self.ingestion.store)
        with FormalSchedulerLock(lock_path):
            is_resume = job_id is not None
            if job_id is None:
                job_id = self.checkpoint_store.create_job(
                    exchange=self.adapter.exchange_name,
                    market_type="perp",
                    symbol=sym,
                    data_type=data_type,
                    timeframe=timeframe,
                    start_time=s_dt,
                    end_time=e_dt,
                    availability_basis=availability_basis,
                    page_limit=effective_limit,
                )
            with self.checkpoint_store.job_lock(job_id):
                job = self.checkpoint_store.get_job(job_id)
                if job is None:
                    raise DataContractError(f"R3-P0-05: 未找到回补任务 {job_id!r}")
                # COMPLETED 任务同样必须遵守任务身份校验，禁止冒用
                self._verify_job_identity(
                    job,
                    exchange=self.adapter.exchange_name,
                    market_type="perp",
                    symbol=sym,
                    data_type=data_type,
                    timeframe=timeframe,
                    start_time=s_dt,
                    end_time=e_dt,
                    availability_basis=availability_basis,
                    effective_limit=effective_limit,
                )
                if job["status"] == "COMPLETED":
                    return job

                cursor = job["cursor_time"]
                pages_fetched = int(job["pages_fetched"])
                rows_written = int(job["rows_written"])
                attempt_inserted = int(job["attempt_inserted_rows"])
                duplicate_hits = int(job["duplicate_hit_rows"])
                last_cursor = cursor
                # FINAL-P0-04: 仅恢复任务时继承已持久化的 UNKNOWN 或无基线状态；新建任务初始为确定归属
                attribution_uncertain = is_resume and (job["job_committed_rows"] == "UNKNOWN" or rows_written == 0)

                for _ in range(max_pages):
                    if cursor >= e_dt:
                        committed_val = None if attribution_uncertain else rows_written
                        self.checkpoint_store.update_checkpoint(
                            job_id,
                            cursor_time=e_dt,
                            status="COMPLETED",
                            pages_fetched=pages_fetched,
                            rows_written=rows_written,
                            attempt_inserted_rows=attempt_inserted,
                            duplicate_hit_rows=duplicate_hits,
                            job_committed_rows=committed_val,
                        )
                        return self.checkpoint_store.get_job(job_id) or {}

                    try:
                        rows = self._fetch_page(
                            data_type=data_type,
                            symbol=sym,
                            timeframe=timeframe,
                            cursor=cursor,
                            req_end_inclusive=req_end_inclusive,
                            effective_limit=effective_limit,
                        )
                    except DataContractError:
                        self.checkpoint_store.update_checkpoint(
                            job_id,
                            cursor_time=last_cursor,
                            status="FAILED",
                            pages_fetched=pages_fetched,
                            rows_written=rows_written,
                            attempt_inserted_rows=attempt_inserted,
                            duplicate_hit_rows=duplicate_hits,
                            job_committed_rows=None if attribution_uncertain else rows_written,
                            mark_job_committed_unknown=attribution_uncertain,
                            error_message="OUT_OF_RANGE_RESPONSE_NO_PROGRESS",
                        )
                        raise
                    pages_fetched += 1
                    if not rows:
                        committed_val = None if attribution_uncertain else rows_written
                        self.checkpoint_store.update_checkpoint(
                            job_id,
                            cursor_time=e_dt,
                            status="COMPLETED",
                            pages_fetched=pages_fetched,
                            rows_written=rows_written,
                            attempt_inserted_rows=attempt_inserted,
                            duplicate_hit_rows=duplicate_hits,
                            job_committed_rows=committed_val,
                        )
                        return self.checkpoint_store.get_job(job_id) or {}

                    # R3-P0-05-B: 严格半开区间过滤 [start_time, end_time)
                    in_range = [
                        r
                        for r in rows
                        if s_dt <= r["event_time"] < e_dt and r["event_time"] >= cursor
                    ]
                    if not in_range:
                        # FINAL-P0-04-B: 全部位于区间外的响应（含短页）不得冒充合法空页标记 COMPLETED
                        self.checkpoint_store.update_checkpoint(
                            job_id,
                            cursor_time=last_cursor,
                            status="FAILED",
                            pages_fetched=pages_fetched,
                            rows_written=rows_written,
                            attempt_inserted_rows=attempt_inserted,
                            duplicate_hit_rows=duplicate_hits,
                            job_committed_rows=None if attribution_uncertain else rows_written,
                            mark_job_committed_unknown=attribution_uncertain,
                            error_message="OUT_OF_RANGE_RESPONSE_NO_PROGRESS",
                        )
                        raise DataContractError("FINAL-P0-04: 分页响应全部位于有效区间外，拒绝推进游标或提前完成")

                    # 仅对已完成的参考 K 线入库；Funding/OI 均为已观察状态
                    ingest_rows = [r for r in in_range if r.get("is_final", True)]
                    unfinalized_rows = [r for r in in_range if not r.get("is_final", True)]

                    if ingest_rows:
                        by_tf: dict[str, list[dict[str, Any]]] = {}
                        for rec in ingest_rows:
                            by_tf.setdefault(str(rec.get("timeframe") or timeframe), []).append(rec)
                        for tf_key, tf_recs in by_tf.items():
                            res = self.ingestion.ingest_records(
                                exchange=self.adapter.exchange_name,
                                market_type="perp",
                                symbol=sym,
                                data_type=data_type,
                                timeframe=tf_key,
                                records=tf_recs,
                            )
                            inserted = int(res.get("inserted_rows", 0))
                            dups = max(0, len(tf_recs) - inserted)
                            rows_written += inserted
                            attempt_inserted += inserted
                            duplicate_hits += dups
                            if is_resume and dups > 0:
                                attribution_uncertain = True

                    if unfinalized_rows:
                        # FINAL-P0-04-A: 未完成参考 K 线不得推进游标跳过，停在最早待确认时间槽并标 PARTIAL_PENDING_FINAL
                        next_pending = min(r["event_time"] for r in unfinalized_rows)
                        self.checkpoint_store.update_checkpoint(
                            job_id,
                            cursor_time=next_pending,
                            status="PARTIAL_PENDING_FINAL",
                            pages_fetched=pages_fetched,
                            rows_written=rows_written,
                            attempt_inserted_rows=attempt_inserted,
                            duplicate_hit_rows=duplicate_hits,
                            job_committed_rows=None if attribution_uncertain else rows_written,
                            mark_job_committed_unknown=attribution_uncertain,
                        )
                        return self.checkpoint_store.get_job(job_id) or {}

                    max_ts = max(r["event_time"] for r in ingest_rows)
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
                            job_committed_rows=None if attribution_uncertain else rows_written,
                            mark_job_committed_unknown=attribution_uncertain,
                            error_message="PAGINATION_STALLED",
                        )
                        raise DataContractError("R3-P0-05: 历史分页游标未前进")

                    last_cursor = next_cursor
                    cursor = next_cursor
                    # R3-P0-05-C: 终止判断严格使用与实际请求相同的 effective_limit
                    is_done = len(rows) < effective_limit or cursor >= e_dt
                    status = "COMPLETED" if is_done else "RUNNING"
                    self.checkpoint_store.update_checkpoint(
                        job_id,
                        cursor_time=min(cursor, e_dt),
                        status=status,
                        pages_fetched=pages_fetched,
                        rows_written=rows_written,
                        attempt_inserted_rows=attempt_inserted,
                        duplicate_hit_rows=duplicate_hits,
                        job_committed_rows=None if attribution_uncertain else rows_written,
                        mark_job_committed_unknown=attribution_uncertain,
                    )
                    if status == "COMPLETED":
                        return self.checkpoint_store.get_job(job_id) or {}

                committed_val = None if attribution_uncertain else rows_written
                self.checkpoint_store.update_checkpoint(
                    job_id,
                    cursor_time=min(cursor, e_dt),
                    status="PAUSED_MAX_PAGES",
                    pages_fetched=pages_fetched,
                    rows_written=rows_written,
                    attempt_inserted_rows=attempt_inserted,
                    duplicate_hit_rows=duplicate_hits,
                    job_committed_rows=committed_val,
                )
                return self.checkpoint_store.get_job(job_id) or {}
