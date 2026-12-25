"""PHASE 2.5-D Open Interest 状态数据重采样与缺失分类（严禁对 OI 求和、严禁未来回填）。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Sequence

from data.derivatives.contracts import OpenInterestRecord


class OIGapStatus(str, Enum):
    NO_DATA = "NO_DATA"
    OUT_OF_RETENTION = "OUT_OF_RETENTION"
    NOT_LISTED = "NOT_LISTED"
    SOURCE_UNAVAILABLE = "SOURCE_UNAVAILABLE"
    RATE_LIMITED = "RATE_LIMITED"
    UNKNOWN = "UNKNOWN"


def resample_oi_state(
    records: Sequence[OpenInterestRecord],
    *,
    bucket_start: datetime,
    bucket_end: datetime,
    decision_time: datetime,
    strict_pit: bool = True,
) -> OpenInterestRecord | None:
    """返回指定时间桶 [bucket_start, bucket_end) 内、在 decision_time 已可见的最后一条 OI 状态快照。

    P1-01: 禁止混合不同交易所/市场/标的/单位/周期，严禁在严格研究模式下使用 UNVERIFIED/ESTIMATED。
    """
    b_start = bucket_start.astimezone(timezone.utc)
    b_end = bucket_end.astimezone(timezone.utc)
    cutoff = decision_time.astimezone(timezone.utc)
    if b_end <= b_start:
        raise ValueError("bucket_end 必须严格晚于 bucket_start")
    if not records:
        return None
    if len({r.exchange for r in records}) > 1:
        raise ValueError("禁止混合不同交易所 OI 重采样")
    if len({r.market_type for r in records}) > 1:
        raise ValueError("禁止混合不同市场类型 OI 重采样")
    if len({r.symbol for r in records}) > 1:
        raise ValueError("禁止混合不同标的 OI 重采样")
    units = {r.open_interest_unit for r in records}
    if len(units) > 1:
        raise ValueError(f"禁止混合不同 OI 单位重采样: {sorted(units)}")
    if len({r.period for r in records}) > 1:
        raise ValueError("禁止混合不同 OI period 重采样")
    if strict_pit:
        for r in records:
            if r.availability_basis in {"UNVERIFIED_FINAL_ONLY", "ESTIMATED_CONSERVATIVE_MODEL"}:
                raise ValueError(f"P1-01: 严格研究 OI 重采样禁止使用 {r.availability_basis}")

    eligible = [
        r
        for r in records
        if b_start <= r.event_time < b_end
        and r.available_time <= cutoff
        and r.received_time <= cutoff
    ]
    if not eligible:
        return None
    eligible.sort(key=lambda r: (r.event_time, r.received_time, r.data_version))
    return eligible[-1]
