"""PHASE 2.6 数据质量与异常监控数据模型（不可变、UTC 带时区、精确 Decimal）。"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum
from typing import Any, Mapping, Sequence

from data.contracts import DataContractError, parse_data_version_num


def require_utc(dt: datetime, field_name: str) -> datetime:
    if not isinstance(dt, datetime) or dt.tzinfo is None or dt.utcoffset() is None:
        raise DataContractError(f"PHASE 2.6: 时间字段 {field_name!r} 必须为带时区 UTC datetime")
    return dt.astimezone(timezone.utc)


def _iso_us(val: Any) -> str | None:
    if val is None:
        return None
    if isinstance(val, datetime):
        return require_utc(val, "timestamp").isoformat(timespec="microseconds")
    return require_utc(datetime.fromisoformat(str(val)), "timestamp").isoformat(timespec="microseconds")


def compute_quality_input_evidence_digest(
    records: Sequence[Mapping[str, Any]],
    *,
    exchange: str,
    market_type: str,
    symbol: str,
    data_type: str,
    timeframe: str,
    origin_type: str = "EXCHANGE_NATIVE",
    query_mode: str = "",
) -> str:
    """R5 P0-B: 确定性规范化质量评估输入证据集合 SHA-256（供 DataQualityMonitor 与 DatasetService 共用）。"""
    ex = exchange.strip().lower()
    mt = market_type.strip().lower()
    sym = symbol.strip().upper()
    dt_name = data_type.strip().lower()
    tf = timeframe.strip()
    orig = origin_type.strip().upper()
    qm = query_mode.strip().upper()

    norm_items: list[dict[str, Any]] = []
    for r in records:
        sub = str(r.get("rate_kind") or r.get("subtype") or "").strip().upper() if dt_name == "funding_rate" else ""
        raw_v = r.get("data_version_num")
        vnum = int(raw_v) if raw_v is not None else parse_data_version_num(str(r.get("data_version") or "v1"))
        norm_items.append(
            {
                "exchange": ex,
                "market_type": mt,
                "symbol": sym,
                "data_type": dt_name,
                "timeframe": tf,
                "origin_type": orig,
                "query_mode": qm,
                "event_time": _iso_us(r.get("event_time")),
                "subtype": sub,
                "data_version_num": vnum,
                "revision_id": str(r.get("revision_id") or ""),
                "content_hash": str(r.get("content_hash") or ""),
                "availability_basis": str(r.get("availability_basis") or ""),
                "available_time": _iso_us(r.get("available_time")),
                "received_time": _iso_us(r.get("received_time")),
                "source_publish_time": _iso_us(r.get("source_publish_time")),
            }
        )
    encoded_items = sorted(
        json.dumps(item, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        for item in norm_items
    )
    payload = json.dumps(
        {
            "exchange": ex,
            "market_type": mt,
            "symbol": sym,
            "data_type": dt_name,
            "timeframe": tf,
            "origin_type": orig,
            "query_mode": qm,
            "items": encoded_items,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


class AnomalyType(str, Enum):
    MISSING_SLOT = "MISSING_SLOT"
    DUPLICATE_EVENT = "DUPLICATE_EVENT"
    LATE_ARRIVAL = "LATE_ARRIVAL"
    REVISION_DETECTED = "REVISION_DETECTED"
    CONFLICTING_VERSION = "CONFLICTING_VERSION"
    OHLC_INTEGRITY = "OHLC_INTEGRITY"
    PRICE_JUMP = "PRICE_JUMP"
    ZERO_VOLUME_STALE = "ZERO_VOLUME_STALE"
    TIMESTAMP_MISALIGNED = "TIMESTAMP_MISALIGNED"
    NEGATIVE_OR_INVALID_VALUE = "NEGATIVE_OR_INVALID_VALUE"
    CLOCK_SKEW = "CLOCK_SKEW"
    STALE_MARKET_DATA = "STALE_MARKET_DATA"
    HEARTBEAT_TIMEOUT = "HEARTBEAT_TIMEOUT"
    ABNORMAL_SPREAD = "ABNORMAL_SPREAD"
    IDENTITY_MISMATCH = "IDENTITY_MISMATCH"


class AnomalySeverity(str, Enum):
    INFO = "INFO"
    WARNING = "WARNING"
    CRITICAL = "CRITICAL"


class DataQualityStatus(str, Enum):
    HEALTHY = "HEALTHY"
    DEGRADED = "DEGRADED"
    UNHEALTHY = "UNHEALTHY"
    NO_DATA = "NO_DATA"


@dataclass(frozen=True)
class DataAnomalyEvent:
    """单条确定性数据质量异常事件（持久化保留，禁止静默删除）。"""

    anomaly_type: AnomalyType
    severity: AnomalySeverity
    exchange: str
    market_type: str
    symbol: str
    data_type: str
    timeframe: str
    event_time: datetime
    detected_at: datetime
    details: str
    metric_value: Decimal | None = None
    threshold: Decimal | None = None
    anomaly_id: str = ""

    def __post_init__(self) -> None:
        ev = require_utc(self.event_time, "event_time")
        det = require_utc(self.detected_at, "detected_at")
        object.__setattr__(self, "event_time", ev)
        object.__setattr__(self, "detected_at", det)
        if not self.anomaly_id:
            raw = "|".join([
                self.anomaly_type.value,
                self.severity.value,
                self.exchange.strip().lower(),
                self.market_type.strip().lower(),
                self.symbol.strip().upper(),
                self.data_type.strip().lower(),
                self.timeframe.strip(),
                ev.isoformat(),
                self.details,
            ])
            object.__setattr__(self, "anomaly_id", f"anom_{hashlib.sha256(raw.encode('utf-8')).hexdigest()[:20]}")


@dataclass(frozen=True)
class DataQualityReport:
    """单分区单时间窗的数据质量评估报告。"""

    exchange: str
    market_type: str
    symbol: str
    data_type: str
    timeframe: str
    window_start: datetime
    window_end: datetime
    evaluated_at: datetime
    status: DataQualityStatus
    expected_slots: int
    observed_slots: int
    missing_slots: int
    duplicate_count: int
    late_count: int
    revision_count: int
    critical_count: int
    warning_count: int
    completeness_ratio: Decimal | None  # due_slots == 0 时保持 None，禁止静默填 0
    anomalies: tuple[DataAnomalyEvent, ...] = field(default_factory=tuple)
    report_id: str = ""
    theoretical_slots: int = 0
    due_slots: int = 0
    pending_slots: int = 0
    detector_version: str = "dq_v2"
    decision_time: datetime | None = None
    research_as_of: datetime | None = None
    data_cutoff: datetime | None = None
    effective_cutoff: datetime | None = None
    report_content_digest: str = ""
    query_mode: str | None = None
    trusted_data_zone: str | None = None
    threshold_policy_digest: str = ""
    coverage_status: str = "VERIFIED"
    coverage_verified: bool = True
    input_evidence_digest: str = ""

    def __post_init__(self) -> None:
        ws = require_utc(self.window_start, "window_start")
        we = require_utc(self.window_end, "window_end")
        ea = require_utc(self.evaluated_at, "evaluated_at")
        if we <= ws:
            raise DataContractError("PHASE 2.6: window_end 必须严格晚于 window_start")
        object.__setattr__(self, "window_start", ws)
        object.__setattr__(self, "window_end", we)
        object.__setattr__(self, "evaluated_at", ea)
        if self.decision_time is not None:
            object.__setattr__(self, "decision_time", require_utc(self.decision_time, "decision_time"))
        if self.research_as_of is not None:
            object.__setattr__(self, "research_as_of", require_utc(self.research_as_of, "research_as_of"))
        if self.data_cutoff is not None:
            object.__setattr__(self, "data_cutoff", require_utc(self.data_cutoff, "data_cutoff"))
        if self.effective_cutoff is not None:
            object.__setattr__(self, "effective_cutoff", require_utc(self.effective_cutoff, "effective_cutoff"))
        # P26-P0-01: 完整规范化报告内容摘要（含全部异常明细），防止同 report_id 同统计异明细覆盖
        anom_digest_parts = sorted(
            "|".join([
                a.anomaly_type.value,
                a.severity.value,
                a.event_time.isoformat(),
                a.details,
                str(a.metric_value) if a.metric_value is not None else "",
                str(a.threshold) if a.threshold is not None else "",
            ])
            for a in self.anomalies
        )
        digest_raw = "|".join([
            self.exchange.strip().lower(),
            self.market_type.strip().lower(),
            self.symbol.strip().upper(),
            self.data_type.strip().lower(),
            self.timeframe.strip(),
            ws.isoformat(),
            we.isoformat(),
            ea.isoformat(),
            self.status.value,
            str(self.expected_slots),
            str(self.observed_slots),
            str(self.missing_slots),
            str(self.duplicate_count),
            str(self.late_count),
            str(self.revision_count),
            str(self.critical_count),
            str(self.warning_count),
            str(self.completeness_ratio) if self.completeness_ratio is not None else "",
            str(self.theoretical_slots),
            str(self.due_slots),
            str(self.pending_slots),
            self.detector_version,
            self.decision_time.isoformat() if self.decision_time else "",
            self.research_as_of.isoformat() if self.research_as_of else "",
            self.data_cutoff.isoformat() if self.data_cutoff else "",
            self.effective_cutoff.isoformat() if self.effective_cutoff else "",
            self.query_mode or "",
            self.trusted_data_zone or "",
            self.threshold_policy_digest,
            self.coverage_status,
            str(self.coverage_verified),
            self.input_evidence_digest,
            ";".join(anom_digest_parts),
        ])
        computed_digest = hashlib.sha256(digest_raw.encode("utf-8")).hexdigest()
        object.__setattr__(self, "report_content_digest", computed_digest)
        if not self.report_id:
            raw = "|".join([
                self.exchange.strip().lower(),
                self.market_type.strip().lower(),
                self.symbol.strip().upper(),
                self.data_type.strip().lower(),
                self.timeframe.strip(),
                ws.isoformat(),
                we.isoformat(),
                ea.isoformat(),
                self.status.value,
                str(self.observed_slots),
                str(self.missing_slots),
                self.detector_version,
                self.effective_cutoff.isoformat() if self.effective_cutoff else "",
            ])
            object.__setattr__(self, "report_id", f"dqr_{hashlib.sha256(raw.encode('utf-8')).hexdigest()[:20]}")
