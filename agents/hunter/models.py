"""PHASE 3 R1 Market Hunter 结构化研究模型与完整性摘要（严禁任何下单或杠杆指令）。"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

_FORBIDDEN_TRADING_KEYS = frozenset(
    {"order", "orders", "side", "size", "quantity", "qty", "leverage", "stop_loss", "take_profit", "execute", "trade_action"}
)

HunterRunStatus = Literal[
    "COMPLETED",
    "NO_ANOMALIES",
    "INSUFFICIENT_DATA",
    "QUALITY_REJECTED",
    "PARTIAL_SCAN",
    "REJECTED",
    "FAILED",
]


def canonical_sha256(obj: Any) -> str:
    raw = json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


class AnomalySignal(BaseModel):
    """确定性异常信号（完整系列身份与前后输入证据可追溯）。"""

    model_config = ConfigDict(frozen=True)

    signal_id: str
    exchange: str = "binance"
    market_type: str
    symbol: str
    data_type: str = "ohlcv"
    timeframe: str
    origin_type: str = "EXCHANGE_NATIVE"
    anomaly_type: Literal["PRICE_JUMP", "VOLUME_SURGE", "FUNDING_EXTREME"]
    event_time: datetime
    decision_time: datetime | None = None
    effective_cutoff: datetime | None = None
    metric_value: Decimal
    threshold: Decimal
    baseline_value: Decimal | None = None
    baseline_window_start: datetime | None = None
    baseline_window_end: datetime | None = None
    baseline_sample_count: int | None = None
    source_revision_ids: tuple[str, ...] = ()
    source_content_hashes: tuple[str, ...] = ()
    input_evidence_digest: str = ""
    detector_version: str = "hunter_v1.1"
    threshold_config_digest: str = ""
    revision_id: str
    content_hash: str
    details: str


class AIHypothesisDraft(BaseModel):
    """严格的 AI 假设输出 Schema（禁止交易字段、禁止空标题/理由、禁止错误类型）。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    symbol: str = Field(min_length=1)
    exchange: str | None = None
    market_type: str | None = None
    title: str = Field(min_length=1)
    rationale: str = Field(min_length=1)
    evidence_signal_ids: list[str] = Field(min_length=1)
    confidence_label: Literal["LOW", "MEDIUM", "HIGH"]

    @field_validator("symbol", "title", "rationale")
    @classmethod
    def _non_blank(cls, v: str) -> str:
        s = v.strip()
        if not s:
            raise ValueError("字段不能为空白")
        return s

    @field_validator("evidence_signal_ids", mode="before")
    @classmethod
    def _strict_str_list(cls, v: Any) -> Any:
        if not isinstance(v, list):
            raise ValueError("evidence_signal_ids 必须为字符串列表")
        for x in v:
            if not isinstance(x, str) or not x.strip():
                raise ValueError("evidence_signal_ids 元素必须为非空字符串")
        return v


class AIHypothesisEnvelope(BaseModel):
    model_config = ConfigDict(frozen=True, extra="allow")

    hypotheses: list[AIHypothesisDraft]

    @field_validator("hypotheses", mode="before")
    @classmethod
    def _no_forbidden_keys(cls, v: Any) -> Any:
        if not isinstance(v, list):
            raise ValueError("hypotheses 必须为列表")
        for item in v:
            if isinstance(item, dict) and (_FORBIDDEN_TRADING_KEYS & {k.lower() for k in item.keys()}):
                bad = sorted(_FORBIDDEN_TRADING_KEYS & {k.lower() for k in item.keys()})
                raise ValueError(f"AI 假设禁止包含交易执行字段: {bad}")
        return v


class ResearchHypothesis(BaseModel):
    """基于异常信号与冻结数据集生成的研究假设草案（仅供后续研究与人工评审）。"""

    model_config = ConfigDict(frozen=True)

    hypothesis_id: str
    dataset_version_id: str
    manifest_digest: str
    exchange: str = "binance"
    market_type: str = "perp"
    symbol: str
    title: str
    rationale: str
    evidence_signal_ids: tuple[str, ...]
    confidence_label: Literal["LOW", "MEDIUM", "HIGH"] = "LOW"
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class HunterRunReport(BaseModel):
    """Market Hunter 单次运行完整记录（含失败、无信号、资格拒绝、报告摘要，禁止删除与篡改）。"""

    model_config = ConfigDict(frozen=True)

    run_id: str
    trace_id: str
    dataset_version_id: str
    manifest_digest: str
    decision_time: datetime
    status: HunterRunStatus
    error_code: str | None = None
    config_version_id: str | None = None
    config_hash: str | None = None
    scanned_symbols: tuple[str, ...]
    series_count: int = 0
    completed_detectors_count: int = 0
    skipped_detectors_count: int = 0
    quality_rejected_count: int = 0
    coverage_status: Literal["FULL", "PARTIAL", "INSUFFICIENT", "QUALITY_REJECTED"] = "FULL"
    skipped_reasons: tuple[str, ...] = ()
    signals: tuple[AnomalySignal, ...] = ()
    hypotheses: tuple[ResearchHypothesis, ...] = ()
    rejection_reasons: tuple[str, ...] = ()
    ai_usage_id: str | None = None
    ai_model_tier: str | None = None
    ai_cost_usd: Decimal = Decimal("0")
    report_content_digest: str = ""
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


def compute_report_content_digest(report: HunterRunReport) -> str:
    payload = report.model_dump(mode="json", exclude={"report_content_digest"})
    return canonical_sha256(payload)
