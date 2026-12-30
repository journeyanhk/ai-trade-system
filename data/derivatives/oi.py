"""PHASE 2.5-D Open Interest 状态数据重采样与缺失分类（严禁对 OI 求和、严禁未来回填）。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Sequence

from data.contracts import DataContractError, parse_data_version_num
from data.derivatives.contracts import OpenInterestRecord


def _require_utc(dt: datetime, name: str) -> datetime:
    if not isinstance(dt, datetime) or dt.tzinfo is None or dt.utcoffset() is None:
        raise DataContractError(f"R2-P1-03: OI 时间参数 {name!r} 必须为带时区 UTC datetime")
    return dt.astimezone(timezone.utc)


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
    query_mode: str = "OBSERVED_AS_OF",
    research_as_of: datetime | None = None,
    data_cutoff: datetime | None = None,
    strict_pit: bool = True,
) -> OpenInterestRecord | None:
    """返回指定时间桶 [bucket_start, bucket_end) 内、在 effective_cutoff 已可见的最后一条 OI 状态快照。

    P1-01 / R2-P1-03: 拒绝 naive datetime、禁止混标/混周期/混来源、使用数值 data_version_num 排序。
    """
    b_start = _require_utc(bucket_start, "bucket_start")
    b_end = _require_utc(bucket_end, "bucket_end")
    cutoff = _require_utc(decision_time, "decision_time")
    if research_as_of is not None:
        cutoff = min(cutoff, _require_utc(research_as_of, "research_as_of"))
    if data_cutoff is not None:
        cutoff = min(cutoff, _require_utc(data_cutoff, "data_cutoff"))
    if query_mode not in {"OBSERVED_AS_OF", "MARKET_AS_OF"}:
        raise DataContractError(f"R2-P1-03: 非法的 OI query_mode: {query_mode!r}")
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
    if len({r.availability_basis for r in records}) > 1 and strict_pit:
        raise ValueError("R2-P1-03: 严格研究 OI 重采样禁止混合不同 availability_basis")
    if strict_pit:
        for r in records:
            if r.availability_basis in {"UNVERIFIED_FINAL_ONLY", "ESTIMATED_CONSERVATIVE_MODEL"}:
                raise ValueError(f"P1-01: 严格研究 OI 重采样禁止使用 {r.availability_basis}")

    eligible: list[OpenInterestRecord] = []
    for r in records:
        if not (b_start <= r.event_time < b_end):
            continue
        if query_mode == "OBSERVED_AS_OF":
            if r.availability_basis != "OBSERVED_LIVE":
                continue
            if r.available_time <= cutoff and r.received_time <= cutoff:
                eligible.append(r)
        else:
            if r.availability_basis != "EXCHANGE_HISTORY_RECONSTRUCTED":
                continue
            if r.source_publish_time is not None and r.available_time <= cutoff and r.source_publish_time <= cutoff:
                eligible.append(r)

    if not eligible:
        return None
    # FINAL-P1-02-B: 先按 PIT 过滤，再按权威数值版本优先级选择（防止晚收到的旧 v2 覆盖 v10）
    eligible.sort(key=lambda r: (r.event_time, parse_data_version_num(r.data_version), r.received_time))
    return eligible[-1]
