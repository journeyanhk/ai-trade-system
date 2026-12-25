"""PHASE 2.5-A Funding 结算周期证据模型与历史有效区间解析器（关闭 R3-P1-02）。"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Sequence

SUPPORTED_FUNDING_INTERVALS = (1, 4, 8)
VALID_INTERVAL_STATUSES = {"CONFIRMED", "ESTIMATED", "UNKNOWN"}


def _ensure_utc(dt: datetime, name: str) -> datetime:
    if not isinstance(dt, datetime) or dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"{name} 必须为带时区 UTC datetime")
    return dt.astimezone(timezone.utc)


def compute_funding_economic_event_id(
    *,
    exchange: str,
    market_type: str,
    symbol: str,
    settlement_time: datetime,
    economic_event_kind: str = "SETTLED",
) -> str:
    """P0-03: 稳定经济事件身份（独立于 timeframe、周期证据、来源可信度与修订号）。"""
    ts = _ensure_utc(settlement_time, "settlement_time")
    raw = "|".join(
        [
            exchange.strip().lower(),
            market_type.strip().lower(),
            symbol.strip().upper(),
            ts.isoformat(),
            economic_event_kind.strip().upper(),
        ]
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]


@dataclass(frozen=True)
class FundingIntervalEvidence:
    """单条 Funding 结算周期证据记录。"""

    interval_status: str  # CONFIRMED | ESTIMATED | UNKNOWN
    interval_hours: int | None
    interval_evidence_type: str  # EXCHANGE_OFFICIAL_SCHEDULE | INFERRED_FROM_TIMESTAMPS | NONE
    interval_source: str
    interval_verified_at: datetime | None = None
    interval_effective_from: datetime | None = None
    interval_effective_to: datetime | None = None
    interval_inference_method: str | None = None
    schedule_version_id: str | None = None
    exchange: str | None = None
    symbol: str | None = None

    @property
    def interval_evidence_id(self) -> str:
        raw = "|".join(
            [
                (self.exchange or "").strip().lower(),
                (self.symbol or "").strip().upper(),
                self.interval_status,
                str(self.interval_hours),
                self.interval_evidence_type,
                self.interval_source,
                self.interval_effective_from.isoformat() if self.interval_effective_from else "",
                self.interval_effective_to.isoformat() if self.interval_effective_to else "",
                self.interval_verified_at.isoformat() if self.interval_verified_at else "",
                self.schedule_version_id or "",
            ]
        )
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]

    def __post_init__(self) -> None:
        st = self.interval_status.strip().upper()
        if st not in VALID_INTERVAL_STATUSES:
            raise ValueError(f"非法的 interval_status: {self.interval_status!r}")
        object.__setattr__(self, "interval_status", st)
        if st == "UNKNOWN" and self.interval_hours is not None:
            raise ValueError("UNKNOWN 周期证据不得携带非空 interval_hours")
        if st == "CONFIRMED":
            if self.interval_hours is None or self.interval_hours <= 0:
                raise ValueError("CONFIRMED 周期证据必须提供正整数 interval_hours")
            if self.interval_evidence_type != "EXCHANGE_OFFICIAL_SCHEDULE":
                raise ValueError("CONFIRMED 周期证据必须源自 EXCHANGE_OFFICIAL_SCHEDULE，禁止推断冒充")
        if st == "ESTIMATED":
            if self.interval_hours is None or self.interval_hours <= 0:
                raise ValueError("ESTIMATED 周期证据必须提供正整数 interval_hours")
            if not self.interval_inference_method:
                raise ValueError("ESTIMATED 周期证据必须记录 interval_inference_method")


@dataclass(frozen=True)
class FundingScheduleRecord:
    """交易所正式发布的某段历史有效期的资金费用结算周期。"""

    exchange: str
    symbol: str
    interval_hours: int
    effective_from: datetime
    effective_to: datetime | None  # None 表示当前仍生效
    source: str
    verified_at: datetime
    schedule_version_id: str

    def __post_init__(self) -> None:
        if self.interval_hours not in SUPPORTED_FUNDING_INTERVALS:
            raise ValueError(f"不支持的 Funding 周期小时数: {self.interval_hours}")
        ef = _ensure_utc(self.effective_from, "effective_from")
        object.__setattr__(self, "effective_from", ef)
        if self.effective_to is not None:
            et = _ensure_utc(self.effective_to, "effective_to")
            if et <= ef:
                raise ValueError("effective_to 必须严格晚于 effective_from")
            object.__setattr__(self, "effective_to", et)
        object.__setattr__(self, "verified_at", _ensure_utc(self.verified_at, "verified_at"))


class FundingScheduleResolver:
    """按历史有效区间解析周期证据（禁止用当前周期回填历史；相邻推断最高仅得 ESTIMATED）。"""

    def __init__(self, schedules: Sequence[FundingScheduleRecord] = ()) -> None:
        self._schedules: list[FundingScheduleRecord] = list(schedules)

    def add_schedule(self, record: FundingScheduleRecord) -> None:
        self._schedules.append(record)

    def persist_to_index_store(self, index_store: Any) -> list[str]:
        """R3-P0-01: 将全部官方周期规则持久化为不可变证明，重开 Store 后仍可验证反查。"""
        ids: list[str] = []
        for s in self._schedules:
            ev = FundingIntervalEvidence(
                interval_status="CONFIRMED",
                interval_hours=s.interval_hours,
                interval_evidence_type="EXCHANGE_OFFICIAL_SCHEDULE",
                interval_source=s.source,
                interval_verified_at=s.verified_at,
                interval_effective_from=s.effective_from,
                interval_effective_to=s.effective_to,
                schedule_version_id=s.schedule_version_id,
                exchange=s.exchange,
                symbol=s.symbol,
            )
            index_store.record_funding_schedule_proof(
                interval_evidence_id=ev.interval_evidence_id,
                exchange=s.exchange,
                symbol=s.symbol,
                interval_hours=s.interval_hours,
                source=s.source,
                evidence_type="EXCHANGE_OFFICIAL_SCHEDULE",
                effective_from=s.effective_from,
                effective_to=s.effective_to,
                verified_at=s.verified_at,
                schedule_version_id=s.schedule_version_id,
            )
            ids.append(ev.interval_evidence_id)
        return ids

    @classmethod
    def from_index_store(
        cls,
        index_store: Any,
        *,
        exchange: str | None = None,
        symbol: str | None = None,
    ) -> "FundingScheduleResolver":
        """R3-P0-01: 从持久化 SQLite 证明表重建只读 FundingScheduleResolver。"""
        rows = index_store.list_funding_schedule_proofs(exchange=exchange, symbol=symbol)
        schedules = [
            FundingScheduleRecord(
                exchange=r["exchange"],
                symbol=r["symbol"],
                interval_hours=r["interval_hours"],
                effective_from=r["effective_from"],
                effective_to=r["effective_to"],
                source=r["source"],
                verified_at=r["verified_at"],
                schedule_version_id=r["schedule_version_id"],
            )
            for r in rows
            if r["evidence_type"] == "EXCHANGE_OFFICIAL_SCHEDULE"
        ]
        return cls(schedules)

    def resolve_as_of(
        self,
        *,
        exchange: str,
        symbol: str,
        settlement_time: datetime,
        decision_time: datetime,
    ) -> FundingIntervalEvidence:
        """R2-P0-01: 决策时点规则解析（同时约束规则生效范围与知识可见时间 verified_at <= decision_time）。"""
        ts = _ensure_utc(settlement_time, "settlement_time")
        dt = _ensure_utc(decision_time, "decision_time")
        ex_norm = exchange.strip().lower()
        sym_norm = symbol.strip().upper()
        matches = [
            s
            for s in self._schedules
            if s.exchange.strip().lower() == ex_norm
            and s.symbol.strip().upper() == sym_norm
            and s.effective_from <= ts
            and (s.effective_to is None or ts < s.effective_to)
            and s.verified_at <= dt
        ]
        if not matches:
            return FundingIntervalEvidence(
                interval_status="UNKNOWN",
                interval_hours=None,
                interval_evidence_type="NONE",
                interval_source="no_matching_schedule_as_of",
            )
        if len(matches) > 1:
            return FundingIntervalEvidence(
                interval_status="UNKNOWN",
                interval_hours=None,
                interval_evidence_type="NONE",
                interval_source="conflicting_schedule_records",
            )
        s = matches[0]
        return FundingIntervalEvidence(
            interval_status="CONFIRMED",
            interval_hours=s.interval_hours,
            interval_evidence_type="EXCHANGE_OFFICIAL_SCHEDULE",
            interval_source=s.source,
            interval_verified_at=s.verified_at,
            interval_effective_from=s.effective_from,
            interval_effective_to=s.effective_to,
            schedule_version_id=s.schedule_version_id,
            exchange=s.exchange,
            symbol=s.symbol,
        )

    def resolve_for_reconstruction(
        self,
        *,
        exchange: str,
        symbol: str,
        settlement_time: datetime,
    ) -> FundingIntervalEvidence:
        """R2-P0-01: 事后历史成本重建规则解析（仅约束规则适用范围，不限制策略决策知识时间）。"""
        return self.resolve(exchange=exchange, symbol=symbol, settlement_time=settlement_time)

    def resolve(self, *, exchange: str, symbol: str, settlement_time: datetime) -> FundingIntervalEvidence:
        ts = _ensure_utc(settlement_time, "settlement_time")
        ex_norm = exchange.strip().lower()
        sym_norm = symbol.strip().upper()
        matches = [
            s
            for s in self._schedules
            if s.exchange.strip().lower() == ex_norm
            and s.symbol.strip().upper() == sym_norm
            and s.effective_from <= ts
            and (s.effective_to is None or ts < s.effective_to)
        ]
        if not matches:
            # 未找到对应历史官方周期 -> 明确返回 UNKNOWN（绝不默认回退 8h）
            return FundingIntervalEvidence(
                interval_status="UNKNOWN",
                interval_hours=None,
                interval_evidence_type="NONE",
                interval_source="no_matching_schedule",
            )
        if len(matches) > 1:
            # 区间重叠冲突 -> 明确返回 UNKNOWN 防止误用
            return FundingIntervalEvidence(
                interval_status="UNKNOWN",
                interval_hours=None,
                interval_evidence_type="NONE",
                interval_source="conflicting_schedule_records",
            )
        s = matches[0]
        return FundingIntervalEvidence(
            interval_status="CONFIRMED",
            interval_hours=s.interval_hours,
            interval_evidence_type="EXCHANGE_OFFICIAL_SCHEDULE",
            interval_source=s.source,
            interval_verified_at=s.verified_at,
            interval_effective_from=s.effective_from,
            interval_effective_to=s.effective_to,
            schedule_version_id=s.schedule_version_id,
            exchange=s.exchange,
            symbol=s.symbol,
        )

    @staticmethod
    def infer_from_settlement_times(
        settlement_times: Sequence[datetime],
        *,
        tolerance_seconds: int = 5,
    ) -> FundingIntervalEvidence:
        """从历史相邻结算时间戳推断周期（最高仅返回 ESTIMATED，绝不返回 CONFIRMED）。"""
        if len(settlement_times) < 2:
            return FundingIntervalEvidence(
                interval_status="UNKNOWN",
                interval_hours=None,
                interval_evidence_type="NONE",
                interval_source="insufficient_settlement_points",
            )
        sorted_ts = sorted({_ensure_utc(t, "settlement_time") for t in settlement_times})
        if len(sorted_ts) < 2:
            return FundingIntervalEvidence(
                interval_status="UNKNOWN",
                interval_hours=None,
                interval_evidence_type="NONE",
                interval_source="duplicate_settlement_points_only",
            )
        diffs_sec = [(sorted_ts[i] - sorted_ts[i - 1]).total_seconds() for i in range(1, len(sorted_ts))]
        matched_hours: set[int] = set()
        for d in diffs_sec:
            found: int | None = None
            for h in SUPPORTED_FUNDING_INTERVALS:
                if abs(d - h * 3600) <= tolerance_seconds:
                    found = h
                    break
            if found is None:
                # 存在缺口或不规则时间差 -> 拒绝 round() 伪造标准周期
                return FundingIntervalEvidence(
                    interval_status="UNKNOWN",
                    interval_hours=None,
                    interval_evidence_type="NONE",
                    interval_source="irregular_or_gapped_intervals",
                )
            matched_hours.add(found)
        if len(matched_hours) != 1:
            return FundingIntervalEvidence(
                interval_status="UNKNOWN",
                interval_hours=None,
                interval_evidence_type="NONE",
                interval_source="mixed_interval_deltas",
            )
        h = next(iter(matched_hours))
        return FundingIntervalEvidence(
            interval_status="ESTIMATED",
            interval_hours=h,
            interval_evidence_type="INFERRED_FROM_TIMESTAMPS",
            interval_source="adjacent_settlement_deltas",
            interval_inference_method=f"exact_delta_within_{tolerance_seconds}s",
        )
