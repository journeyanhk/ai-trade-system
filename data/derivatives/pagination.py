"""PHASE 2.5 受控历史 Funding 分页器（基于真实结算事件游标，禁止固定 8h 游标）。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Callable


class FundingHistoryPaginator:
    """受控 [start_time, end_time) 历史 SETTLED Funding 分页读取（去重、防空页假完整、无进展停止）。"""

    def __init__(
        self,
        *,
        fetch_page_fn: Callable[..., list[dict[str, Any]]],
        max_pages: int = 100,
        max_no_progress: int = 2,
    ) -> None:
        self._fetch_page_fn = fetch_page_fn
        self.max_pages = max_pages
        self.max_no_progress = max_no_progress

    def fetch_range(
        self,
        *,
        symbol: str,
        start_time: datetime,
        end_time: datetime,
        limit: int = 500,
    ) -> dict[str, Any]:
        s_utc = start_time.astimezone(timezone.utc)
        e_utc = end_time.astimezone(timezone.utc)
        if s_utc >= e_utc:
            raise ValueError("start_time 必须严格早于 end_time")
        sym_norm = symbol.strip().upper()
        cursor = s_utc
        seen_events: dict[datetime, dict[str, Any]] = {}
        pages = 0
        no_progress = 0
        stop_reason = "REACHED_END"

        while cursor < e_utc and pages < self.max_pages:
            fetch_end = e_utc - timedelta(milliseconds=1)
            batch = self._fetch_page_fn(
                symbol=sym_norm,
                start_time=cursor,
                end_time=fetch_end,
                limit=limit,
            )
            pages += 1
            if not batch:
                stop_reason = "EMPTY_PAGE_COVERAGE_UNCONFIRMED"
                break

            for row in batch:
                if str(row.get("symbol", "")).strip().upper() != sym_norm:
                    raise ValueError(f"响应返回错误 symbol: 预期 {sym_norm}，实际 {row.get('symbol')!r}")
                if str(row.get("rate_kind", "")).upper() != "SETTLED":
                    raise ValueError(f"历史 Funding 分页仅允许 SETTLED，拒绝 {row.get('rate_kind')!r}")

            batch.sort(key=lambda r: r["event_time"].astimezone(timezone.utc))
            valid_new = 0
            max_ev: datetime | None = None
            for row in batch:
                ev_t = row["event_time"].astimezone(timezone.utc)
                if not (s_utc <= ev_t < e_utc):
                    continue
                if ev_t not in seen_events:
                    seen_events[ev_t] = row
                    valid_new += 1
                else:
                    prev_row = seen_events[ev_t]
                    if (
                        prev_row.get("funding_rate") != row.get("funding_rate")
                        or prev_row.get("mark_price") != row.get("mark_price")
                        or prev_row.get("settlement_price") != row.get("settlement_price")
                    ):
                        raise ValueError(f"相同结算时间 {ev_t.isoformat()} 出现冲突资金费率或结算价格")
                if max_ev is None or ev_t > max_ev:
                    max_ev = ev_t

            if max_ev is None or valid_new == 0:
                no_progress += 1
                if no_progress >= self.max_no_progress:
                    stop_reason = "NO_PROGRESS_STOPPED"
                    break
                continue

            no_progress = 0
            next_cursor = max_ev + timedelta(milliseconds=1)
            if next_cursor <= cursor:
                no_progress += 1
                if no_progress >= self.max_no_progress:
                    stop_reason = "NO_PROGRESS_STOPPED"
                    break
            else:
                cursor = next_cursor

        if pages >= self.max_pages and cursor < e_utc and stop_reason == "REACHED_END":
            stop_reason = "MAX_PAGES_REACHED"
        records = [seen_events[t] for t in sorted(seen_events)]
        return {
            "symbol": sym_norm,
            "records": records,
            "pages_fetched": pages,
            "stop_reason": stop_reason,
            "next_cursor": cursor if cursor < e_utc else None,
            "coverage_confirmed": False,  # 空页不能直接证明历史完整
        }
