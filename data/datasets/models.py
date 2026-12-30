"""PHASE 2.7 数据集版本、不可变 Manifest、研究资格与血缘绑定正式契约模型。"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum
from typing import Any, Mapping, Sequence

from core.security import DataZone
from data.contracts import DataContractError

DATASET_SCHEMA_VERSION = "2.7.0"


def require_utc(dt: datetime, field_name: str) -> datetime:
    if not isinstance(dt, datetime) or dt.tzinfo is None or dt.utcoffset() is None:
        raise DataContractError(f"PHASE 2.7: 时间字段 {field_name!r} 必须为带时区 UTC datetime")
    return dt.astimezone(timezone.utc)


def _canonical_value(val: Any) -> Any:
    """确定性规范化值编码（严格保留 Decimal 精度与 UTC 微秒 ISO 字符串）。"""
    if val is None or isinstance(val, (bool, int, str)):
        return val
    if isinstance(val, Decimal):
        if not val.is_finite():
            raise DataContractError(f"PHASE 2.7: 非有限 Decimal 禁止进入 Manifest: {val!r}")
        return {"__decimal__": format(val, "f")}
    if isinstance(val, datetime):
        return {"__utc__": require_utc(val, "datetime").isoformat(timespec="microseconds")}
    if isinstance(val, Enum):
        return val.value
    if isinstance(val, (list, tuple)):
        return [_canonical_value(x) for x in val]
    if isinstance(val, Mapping):
        return {str(k): _canonical_value(v) for k, v in sorted(val.items(), key=lambda kv: str(kv[0]))}
    raise DataContractError(f"PHASE 2.7: Manifest 包含不支持的规范化类型: {type(val).__name__}")


def canonical_json_bytes(obj: Any) -> bytes:
    """确定性规范化 UTF-8 JSON 字节编码（无字段拼接歧义，跨进程可稳定复现）。"""
    norm = _canonical_value(obj)
    return json.dumps(norm, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def file_sha256_hex(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


class DatasetLifecycleStatus(str, Enum):
    DRAFT = "DRAFT"
    BUILDING = "BUILDING"
    FROZEN = "FROZEN"
    INVALIDATED = "INVALIDATED"
    FAILED = "FAILED"


class DataQualification(str, Enum):
    RAW_ARCHIVE = "RAW_ARCHIVE"
    EXPLORATORY_RESEARCH = "EXPLORATORY_RESEARCH"
    VERIFIED_PIT = "VERIFIED_PIT"


class DatasetOriginType(str, Enum):
    EXCHANGE_NATIVE = "EXCHANGE_NATIVE"
    DERIVED_AGGREGATION = "DERIVED_AGGREGATION"


@dataclass(frozen=True)
class DatasetSeriesSpec:
    """单个被冻结的市场序列范围说明。"""

    exchange: str
    market_type: str
    symbol: str
    data_type: str
    timeframe: str
    origin_type: DatasetOriginType = DatasetOriginType.EXCHANGE_NATIVE
    source_timeframe: str | None = None
    aggregation_algorithm_version: str | None = None

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "exchange": self.exchange.strip().lower(),
            "market_type": self.market_type.strip().lower(),
            "symbol": self.symbol.strip().upper(),
            "data_type": self.data_type.strip().lower(),
            "timeframe": self.timeframe.strip(),
            "origin_type": self.origin_type.value,
            "source_timeframe": self.source_timeframe.strip() if self.source_timeframe else None,
            "aggregation_algorithm_version": (
                self.aggregation_algorithm_version.strip() if self.aggregation_algorithm_version else None
            ),
        }


@dataclass(frozen=True)
class ExploratoryLatencyModel:
    """模块 I: 探索性历史数据延迟假设模型（严禁升级为 VERIFIED_PIT 或覆盖真实 received_time）。"""

    latency_model_version: str
    configured_latency_seconds: Decimal
    assumption_version: str
    notes: str = ""

    def __post_init__(self) -> None:
        if not self.latency_model_version.strip() or not self.assumption_version.strip():
            raise DataContractError("PHASE 2.7: ExploratoryLatencyModel 必须提供非空版本标识")
        lat = self.configured_latency_seconds if isinstance(self.configured_latency_seconds, Decimal) else Decimal(str(self.configured_latency_seconds))
        if not lat.is_finite() or lat < Decimal("0"):
            raise DataContractError(f"PHASE 2.7: configured_latency_seconds 非法: {self.configured_latency_seconds!r}")
        object.__setattr__(self, "configured_latency_seconds", lat)

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "latency_model_version": self.latency_model_version.strip(),
            "configured_latency_seconds": self.configured_latency_seconds,
            "assumption_version": self.assumption_version.strip(),
            "notes": self.notes,
        }


@dataclass(frozen=True)
class ManifestFileRef:
    """不可变底层数据文件引用及 SHA-256 内容摘要。"""

    file_path: str
    file_sha256: str
    batch_id: str | None = None
    row_count: int | None = None

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "file_path": self.file_path,
            "file_sha256": self.file_sha256,
            "batch_id": self.batch_id,
            "row_count": self.row_count,
        }


@dataclass(frozen=True)
class ManifestRecordEntry:
    """冻结数据集绑定的单条精确市场事件与修订身份（含冻结时刻可见性证据）。"""

    exchange: str
    market_type: str
    symbol: str
    data_type: str
    timeframe: str
    event_time: datetime
    subtype: str
    availability_basis: str
    data_version_num: int
    revision_id: str
    content_hash: str
    available_time: datetime
    received_time: datetime | None
    source_publish_time: datetime | None
    is_final: bool
    origin_type: DatasetOriginType
    source_identity: str
    file_path: str | None = None
    batch_id: str | None = None
    # 派生血缘字段（DERIVED_AGGREGATION 时必填）
    source_timeframe: str | None = None
    aggregation_algorithm_version: str | None = None
    lineage_event_id: str | None = None
    lineage_available_time: datetime | None = None
    component_revisions: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    lineage_history: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    # 不可变序列化载荷（确保重开/新进程与冻结后新增修订完全隔离）
    payload_json: str = ""

    def __post_init__(self) -> None:
        object.__setattr__(self, "event_time", require_utc(self.event_time, "event_time"))
        object.__setattr__(self, "available_time", require_utc(self.available_time, "available_time"))
        if self.received_time is not None:
            object.__setattr__(self, "received_time", require_utc(self.received_time, "received_time"))
        if self.source_publish_time is not None:
            object.__setattr__(self, "source_publish_time", require_utc(self.source_publish_time, "source_publish_time"))
        if self.lineage_available_time is not None:
            object.__setattr__(self, "lineage_available_time", require_utc(self.lineage_available_time, "lineage_available_time"))
        if self.data_version_num < 1:
            raise DataContractError(f"PHASE 2.7: data_version_num 必须 >= 1，收到 {self.data_version_num}")
        if not self.revision_id.strip() or not self.content_hash.strip():
            raise DataContractError("PHASE 2.7: ManifestRecordEntry 必须包含非空 revision_id 与 content_hash")

    def sort_key(self) -> tuple[Any, ...]:
        return (
            self.origin_type.value,
            self.exchange,
            self.market_type,
            self.symbol,
            self.data_type,
            self.timeframe,
            self.event_time.isoformat(timespec="microseconds"),
            self.subtype,
            self.availability_basis,
            self.data_version_num,
            self.revision_id,
            self.lineage_event_id or "",
        )

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "exchange": self.exchange,
            "market_type": self.market_type,
            "symbol": self.symbol,
            "data_type": self.data_type,
            "timeframe": self.timeframe,
            "event_time": self.event_time,
            "subtype": self.subtype,
            "availability_basis": self.availability_basis,
            "data_version_num": self.data_version_num,
            "revision_id": self.revision_id,
            "content_hash": self.content_hash,
            "available_time": self.available_time,
            "received_time": self.received_time,
            "source_publish_time": self.source_publish_time,
            "is_final": self.is_final,
            "origin_type": self.origin_type.value,
            "source_identity": self.source_identity,
            "file_path": self.file_path,
            "batch_id": self.batch_id,
            "source_timeframe": self.source_timeframe,
            "aggregation_algorithm_version": self.aggregation_algorithm_version,
            "lineage_event_id": self.lineage_event_id,
            "lineage_available_time": self.lineage_available_time,
            "component_revisions": list(self.component_revisions),
            "lineage_history": list(self.lineage_history),
            "payload_json": self.payload_json,
        }


@dataclass(frozen=True)
class QualityReportBinding:
    """模块 E: 冻结数据集绑定的质量报告证明元数据。"""

    report_id: str
    report_content_digest: str
    detector_version: str
    threshold_policy_digest: str
    quality_status: str
    coverage_status: str
    coverage_verified: bool
    exchange: str
    market_type: str
    symbol: str
    data_type: str
    timeframe: str
    window_start: datetime
    window_end: datetime
    completeness_ratio: Decimal | None = None
    missing_slots: int = 0
    critical_count: int = 0
    warning_count: int = 0
    query_mode: str | None = None
    trusted_data_zone: str | None = None
    effective_cutoff: datetime | None = None
    input_evidence_digest: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "window_start", require_utc(self.window_start, "window_start"))
        object.__setattr__(self, "window_end", require_utc(self.window_end, "window_end"))
        if self.effective_cutoff is not None:
            object.__setattr__(self, "effective_cutoff", require_utc(self.effective_cutoff, "effective_cutoff"))

    def to_canonical_dict(self) -> dict[str, Any]:
        d: dict[str, Any] = {
            "report_id": self.report_id,
            "report_content_digest": self.report_content_digest,
            "detector_version": self.detector_version,
            "threshold_policy_digest": self.threshold_policy_digest,
            "quality_status": self.quality_status,
            "coverage_status": self.coverage_status,
            "coverage_verified": self.coverage_verified,
            "exchange": self.exchange,
            "market_type": self.market_type,
            "symbol": self.symbol,
            "data_type": self.data_type,
            "timeframe": self.timeframe,
            "window_start": self.window_start,
            "window_end": self.window_end,
            "completeness_ratio": self.completeness_ratio,
            "missing_slots": self.missing_slots,
            "critical_count": self.critical_count,
            "warning_count": self.warning_count,
            "query_mode": self.query_mode,
            "trusted_data_zone": self.trusted_data_zone,
            "effective_cutoff": self.effective_cutoff,
        }
        # R5 P1-B: 兼容 R3 历史 Manifest（无 input_evidence_digest 键时保持原规范序列化摘要不变）
        if self.input_evidence_digest is not None:
            d["input_evidence_digest"] = self.input_evidence_digest
        return d


@dataclass(frozen=True)
class DatasetManifest:
    """不可变规范化数据集清单（内容摘要与运行元数据严格分离）。"""

    dataset_schema_version: str
    dataset_name: str
    dataset_purpose: str
    data_qualification: DataQualification
    data_zone: DataZone
    query_mode: str
    research_as_of: datetime
    data_cutoff: datetime
    window_start: datetime
    window_end: datetime
    asset_universe_version_id: str | None
    source_identity: str
    algorithm_version: str
    assumption_version: str
    series_specs: tuple[DatasetSeriesSpec, ...]
    records: tuple[ManifestRecordEntry, ...]
    file_refs: tuple[ManifestFileRef, ...] = field(default_factory=tuple)
    quality_bindings: tuple[QualityReportBinding, ...] = field(default_factory=tuple)
    latency_model: ExploratoryLatencyModel | None = None
    asset_universe_digest: str | None = None
    asset_universe_rule_version: str | None = None
    unverified_series_keys: tuple[str, ...] = field(default_factory=tuple)
    manifest_digest: str = ""

    def __post_init__(self) -> None:
        object.__setattr__(self, "research_as_of", require_utc(self.research_as_of, "research_as_of"))
        object.__setattr__(self, "data_cutoff", require_utc(self.data_cutoff, "data_cutoff"))
        object.__setattr__(self, "window_start", require_utc(self.window_start, "window_start"))
        object.__setattr__(self, "window_end", require_utc(self.window_end, "window_end"))
        if self.window_end <= self.window_start:
            raise DataContractError("PHASE 2.7: window_end 必须严格晚于 window_start")
        sorted_records = tuple(sorted(self.records, key=lambda r: r.sort_key()))
        sorted_files = tuple(sorted(self.file_refs, key=lambda f: (f.file_path, f.file_sha256)))
        sorted_specs = tuple(
            sorted(
                self.series_specs,
                key=lambda s: (s.origin_type.value, s.exchange, s.market_type, s.symbol, s.data_type, s.timeframe),
            )
        )
        sorted_qr = tuple(
            sorted(
                self.quality_bindings,
                key=lambda q: (q.exchange, q.market_type, q.symbol, q.data_type, q.timeframe, q.report_id),
            )
        )
        object.__setattr__(self, "records", sorted_records)
        object.__setattr__(self, "file_refs", sorted_files)
        object.__setattr__(self, "series_specs", sorted_specs)
        object.__setattr__(self, "quality_bindings", sorted_qr)
        computed = sha256_hex(canonical_json_bytes(self.to_canonical_content_dict()))
        if self.manifest_digest and self.manifest_digest != computed:
            raise DataContractError(
                f"PHASE 2.7: manifest_digest 不匹配（传入={self.manifest_digest[:12]} != 重算={computed[:12]}）"
            )
        object.__setattr__(self, "manifest_digest", computed)

    def to_canonical_content_dict(self) -> dict[str, Any]:
        """仅包含影响研究复现的内容字段（不含 created_at / created_by / dataset_version_id）。"""
        return {
            "dataset_schema_version": self.dataset_schema_version,
            "dataset_name": self.dataset_name,
            "dataset_purpose": self.dataset_purpose,
            "data_qualification": self.data_qualification.value,
            "data_zone": self.data_zone.value,
            "query_mode": self.query_mode,
            "research_as_of": self.research_as_of,
            "data_cutoff": self.data_cutoff,
            "window_start": self.window_start,
            "window_end": self.window_end,
            "asset_universe_version_id": self.asset_universe_version_id,
            "source_identity": self.source_identity,
            "algorithm_version": self.algorithm_version,
            "assumption_version": self.assumption_version,
            "series_specs": [s.to_canonical_dict() for s in self.series_specs],
            "records": [r.to_canonical_dict() for r in self.records],
            "file_refs": [f.to_canonical_dict() for f in self.file_refs],
            "quality_bindings": [q.to_canonical_dict() for q in self.quality_bindings],
            "latency_model": self.latency_model.to_canonical_dict() if self.latency_model else None,
            "asset_universe_digest": self.asset_universe_digest,
            "asset_universe_rule_version": self.asset_universe_rule_version,
            "unverified_series_keys": sorted(self.unverified_series_keys),
        }


@dataclass(frozen=True)
class DatasetVersionRecord:
    """正式 Dataset Version 元数据记录（含生命周期、父版本及替代关系）。"""

    dataset_version_id: str
    dataset_name: str
    dataset_schema_version: str
    dataset_purpose: str
    data_qualification: DataQualification
    status: DatasetLifecycleStatus
    created_at: datetime
    created_by: str
    research_as_of: datetime
    data_cutoff: datetime
    window_start: datetime
    window_end: datetime
    data_zone: DataZone
    query_mode: str
    asset_universe_version_id: str | None
    source_identity: str
    manifest_digest: str
    algorithm_version: str
    assumption_version: str
    quality_policy_digest: str | None = None
    quality_report_ids: tuple[str, ...] = field(default_factory=tuple)
    parent_dataset_version_id: str | None = None
    superseded_by_version_id: str | None = None
    invalidation_reason: str | None = None
    record_count: int = 0
    file_count: int = 0
