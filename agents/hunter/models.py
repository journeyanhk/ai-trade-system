"""PHASE 3 Market Hunter 结构化研究模型（严禁包含任何交易下单或杠杆指令）。"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class AnomalySignal(BaseModel):
    """确定性异常信号（可追溯至具体 revision_id 与 content_hash）。"""

    model_config = ConfigDict(frozen=True)

    signal_id: str
    symbol: str
    market_type: str
    timeframe: str
    anomaly_type: Literal["PRICE_JUMP", "VOLUME_SURGE", "FUNDING_EXTREME"]
    event_time: datetime
    metric_value: Decimal
    threshold: Decimal
    baseline_value: Decimal | None = None
    revision_id: str
    content_hash: str
    details: str


class ResearchHypothesis(BaseModel):
    """基于异常信号与冻结数据集生成的研究假设草案（仅供后续研究与人工评审）。"""

    model_config = ConfigDict(frozen=True)

    hypothesis_id: str
    dataset_version_id: str
    manifest_digest: str
    symbol: str
    title: str
    rationale: str
    evidence_signal_ids: tuple[str, ...]
    confidence_label: Literal["LOW", "MEDIUM", "HIGH"] = "LOW"
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class HunterRunReport(BaseModel):
    """Market Hunter 单次运行完整记录（含失败、无信号及拒绝原因，禁止删除）。"""

    model_config = ConfigDict(frozen=True)

    run_id: str
    trace_id: str
    dataset_version_id: str
    manifest_digest: str
    decision_time: datetime
    status: Literal["COMPLETED", "NO_ANOMALIES", "REJECTED", "FAILED"]
    scanned_symbols: tuple[str, ...]
    skipped_reasons: tuple[str, ...] = ()
    signals: tuple[AnomalySignal, ...] = ()
    hypotheses: tuple[ResearchHypothesis, ...] = ()
    rejection_reasons: tuple[str, ...] = ()
    ai_usage_id: str | None = None
    ai_model_tier: str | None = None
    ai_cost_usd: Decimal = Decimal("0")
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
