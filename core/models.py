"""V2.2 核心数据库模型（PostgreSQL 权威状态表，统一 UTC 时间与精确 NUMERIC）。"""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal

from sqlalchemy import (
    Boolean,
    Date,
    ForeignKey,
    Index,
    Integer,
    JSON,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.orm import Mapped, mapped_column

from core.database import Base, UTCDatetime
from core.time_utils import utc_now

MONEY_TYPE = Numeric(24, 8)
RATIO_TYPE = Numeric(10, 6)


class ConfigSnapshot(Base):
    __tablename__ = "config_snapshots"
    __table_args__ = (
        UniqueConstraint("scope", "version_num", name="uq_config_scope_version"),
        Index(
            "uq_config_active_per_scope",
            "scope",
            unique=True,
            postgresql_where=text("status = 'ACTIVE'"),
            sqlite_where=text("status = 'ACTIVE'"),
        ),
    )

    config_version_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    scope: Mapped[str] = mapped_column(String(32), nullable=False, default="GLOBAL")
    version_num: Mapped[int] = mapped_column(Integer, nullable=False)
    config_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    payload_json: Mapped[dict] = mapped_column(JSON, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="ACTIVE")
    change_reason: Mapped[str] = mapped_column(Text, nullable=False)
    approved_by: Mapped[str] = mapped_column(String(64), nullable=False)
    approved_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False)
    effective_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False)
    created_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)


class ApprovalRequest(Base):
    __tablename__ = "approval_requests"

    request_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    target_type: Mapped[str] = mapped_column(String(64), nullable=False)
    target_id: Mapped[str] = mapped_column(String(64), nullable=False)
    requested_by: Mapped[str] = mapped_column(String(64), nullable=False)
    reason: Mapped[str] = mapped_column(Text, nullable=False)
    payload_json: Mapped[dict] = mapped_column(JSON, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="PENDING")
    reviewed_by: Mapped[str | None] = mapped_column(String(64), nullable=True)
    reviewed_at: Mapped[datetime | None] = mapped_column(UTCDatetime, nullable=True)
    created_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)


class AssetUniverseVersion(Base):
    __tablename__ = "asset_universe_versions"

    universe_version_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    pool_type: Mapped[str] = mapped_column(String(32), nullable=False)
    symbols_json: Mapped[list] = mapped_column(JSON, nullable=False)
    effective_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False)
    approved_by: Mapped[str] = mapped_column(String(64), nullable=False)
    created_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)


class PaperAccount(Base):
    __tablename__ = "paper_accounts"

    account_id: Mapped[str] = mapped_column(String(32), primary_key=True)
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    market_type: Mapped[str] = mapped_column(String(32), nullable=False)
    initial_equity: Mapped[Decimal] = mapped_column(MONEY_TYPE, nullable=False)
    current_equity: Mapped[Decimal] = mapped_column(MONEY_TYPE, nullable=False)
    peak_equity: Mapped[Decimal] = mapped_column(MONEY_TYPE, nullable=False)
    daily_start_equity: Mapped[Decimal] = mapped_column(MONEY_TYPE, nullable=False)
    daily_cutoff_date_shanghai: Mapped[date] = mapped_column(Date, nullable=False)
    allow_short: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    default_leverage: Mapped[Decimal] = mapped_column(RATIO_TYPE, nullable=False, default=Decimal("1"))
    margin_mode: Mapped[str | None] = mapped_column(String(32), nullable=True)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    created_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)
    updated_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)


class KillSwitchState(Base):
    __tablename__ = "kill_switch_states"

    switch_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    scope: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    trigger_level: Mapped[str] = mapped_column(String(32), nullable=False, default="NORMAL")
    reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    triggered_by: Mapped[str | None] = mapped_column(String(64), nullable=True)
    triggered_at: Mapped[datetime | None] = mapped_column(UTCDatetime, nullable=True)
    requires_human_reset: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    reset_approved_by: Mapped[str | None] = mapped_column(String(64), nullable=True)
    reset_at: Mapped[datetime | None] = mapped_column(UTCDatetime, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)


class RiskBudgetSnapshot(Base):
    __tablename__ = "risk_budget_snapshots"

    snapshot_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    account_id: Mapped[str] = mapped_column(ForeignKey("paper_accounts.account_id"), nullable=False)
    total_budget_ratio: Mapped[Decimal] = mapped_column(RATIO_TYPE, nullable=False)
    reserved_ratio: Mapped[Decimal] = mapped_column(RATIO_TYPE, nullable=False, default=Decimal("0"))
    used_ratio: Mapped[Decimal] = mapped_column(RATIO_TYPE, nullable=False, default=Decimal("0"))
    available_ratio: Mapped[Decimal] = mapped_column(RATIO_TYPE, nullable=False)
    created_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)


class RiskReservation(Base):
    __tablename__ = "risk_reservations"

    reservation_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    account_id: Mapped[str] = mapped_column(ForeignKey("paper_accounts.account_id"), nullable=False)
    strategy_version_id: Mapped[str] = mapped_column(String(64), nullable=False)
    symbol: Mapped[str] = mapped_column(String(32), nullable=False)
    planned_risk_ratio: Mapped[Decimal] = mapped_column(RATIO_TYPE, nullable=False)
    planned_notional: Mapped[Decimal] = mapped_column(MONEY_TYPE, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="RESERVED")
    trace_id: Mapped[str] = mapped_column(String(64), nullable=False)
    created_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)
    updated_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)


class RiskReservationEvent(Base):
    __tablename__ = "risk_reservation_events"

    event_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    reservation_id: Mapped[str] = mapped_column(ForeignKey("risk_reservations.reservation_id"), nullable=False)
    event_type: Mapped[str] = mapped_column(String(32), nullable=False)
    delta_ratio: Mapped[Decimal] = mapped_column(RATIO_TYPE, nullable=False)
    detail_json: Mapped[dict] = mapped_column(JSON, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)


class RiskEvent(Base):
    __tablename__ = "risk_events"

    event_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    account_id: Mapped[str] = mapped_column(String(32), nullable=False)
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    severity: Mapped[str] = mapped_column(String(16), nullable=False)
    message: Mapped[str] = mapped_column(Text, nullable=False)
    detail_json: Mapped[dict] = mapped_column(JSON, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)


class AuditChainHead(Base):
    __tablename__ = "audit_chain_head"

    chain_id: Mapped[str] = mapped_column(String(32), primary_key=True, default="GLOBAL")
    last_seq_no: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)


class AuditLog(Base):
    __tablename__ = "audit_logs"

    audit_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    seq_no: Mapped[int] = mapped_column(Integer, nullable=False, unique=True)
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    actor_role: Mapped[str] = mapped_column(String(32), nullable=False)
    actor_id: Mapped[str] = mapped_column(String(64), nullable=False)
    action: Mapped[str] = mapped_column(String(64), nullable=False)
    resource_type: Mapped[str] = mapped_column(String(64), nullable=False)
    resource_id: Mapped[str] = mapped_column(String(64), nullable=False)
    trace_id: Mapped[str] = mapped_column(String(64), nullable=False)
    correlation_id: Mapped[str] = mapped_column(String(64), nullable=False)
    event_id: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    account_id: Mapped[str | None] = mapped_column(String(32), nullable=True)
    strategy_version_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    config_version_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    detail_json: Mapped[dict] = mapped_column(JSON, nullable=False, default=dict)
    prev_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    record_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    created_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)


class SystemBootstrapState(Base):
    """持久化系统首次初始化标记，用于区分 FIRST_INITIALIZATION 与 INCOMPLETE_STATE。"""

    __tablename__ = "system_bootstrap_state"

    bootstrap_id: Mapped[str] = mapped_column(String(32), primary_key=True, default="GLOBAL")
    initialized: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    bootstrap_version: Mapped[str] = mapped_column(String(16), nullable=False, default="V2.2")
    expected_accounts_json: Mapped[list] = mapped_column(JSON, nullable=False)
    expected_kill_switches_json: Mapped[list] = mapped_column(JSON, nullable=False)
    initialized_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)
    updated_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)


class SystemHeartbeat(Base):
    __tablename__ = "system_heartbeats"

    service_name: Mapped[str] = mapped_column(String(64), primary_key=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    last_heartbeat_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False)
    details_json: Mapped[dict] = mapped_column(JSON, nullable=False, default=dict)


class AIBudgetMonthLock(Base):
    """TD-02: 按计费月稳定的单行锁表，防止空月份无预占记录时的多连接并发竞态。"""

    __tablename__ = "ai_budget_month_locks"

    billing_month: Mapped[str] = mapped_column(String(7), primary_key=True)
    created_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)


class AIBudgetReservation(Base):
    __tablename__ = "ai_budget_reservations"

    reservation_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    billing_month: Mapped[str] = mapped_column(String(7), nullable=False)
    task_type: Mapped[str] = mapped_column(String(64), nullable=False)
    model_tier: Mapped[str] = mapped_column(String(32), nullable=False)
    estimated_cost_usd: Mapped[Decimal] = mapped_column(MONEY_TYPE, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="RESERVED")  # RESERVED | SETTLED | RELEASED
    trace_id: Mapped[str] = mapped_column(String(64), nullable=False)
    idempotency_key: Mapped[str | None] = mapped_column(String(128), nullable=True, unique=True)
    request_digest: Mapped[str | None] = mapped_column(String(64), nullable=True)
    created_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)
    updated_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)


class AIBudgetUsage(Base):
    __tablename__ = "ai_budget_usage"

    usage_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    reservation_id: Mapped[str | None] = mapped_column(
        ForeignKey("ai_budget_reservations.reservation_id"), nullable=True, unique=True
    )
    billing_month: Mapped[str] = mapped_column(String(7), nullable=False)  # YYYY-MM (Asia/Shanghai)
    task_type: Mapped[str] = mapped_column(String(64), nullable=False)
    model_tier: Mapped[str] = mapped_column(String(32), nullable=False)
    input_tokens: Mapped[int] = mapped_column(Integer, nullable=False)
    output_tokens: Mapped[int] = mapped_column(Integer, nullable=False)
    cost_usd: Mapped[Decimal] = mapped_column(MONEY_TYPE, nullable=False)
    latency_ms: Mapped[int] = mapped_column(Integer, nullable=False)
    outcome: Mapped[str] = mapped_column(String(64), nullable=False)
    trace_id: Mapped[str] = mapped_column(String(64), nullable=False)
    created_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)


class DatasetVersion(Base):
    __tablename__ = "dataset_versions"

    dataset_version_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    exchange: Mapped[str] = mapped_column(String(32), nullable=False)
    symbol: Mapped[str] = mapped_column(String(32), nullable=False)
    market_type: Mapped[str] = mapped_column(String(16), nullable=False)
    timeframe: Mapped[str] = mapped_column(String(16), nullable=False)
    data_zone: Mapped[str] = mapped_column(String(32), nullable=False)
    start_time: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False)
    end_time: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False)
    data_cutoff: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False)
    record_count: Mapped[int] = mapped_column(Integer, nullable=False)
    checksum: Mapped[str] = mapped_column(String(64), nullable=False)
    created_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)


class DataSnapshot(Base):
    __tablename__ = "data_snapshots"

    snapshot_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    dataset_version_id: Mapped[str] = mapped_column(ForeignKey("dataset_versions.dataset_version_id"), nullable=False)
    research_as_of: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False)
    holdout_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    created_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)


class StrategyRegistry(Base):
    __tablename__ = "strategy_registry"

    strategy_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    strategy_type: Mapped[str] = mapped_column(String(64), nullable=False)
    market_type: Mapped[str] = mapped_column(String(16), nullable=False)
    created_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)


class StrategyVersion(Base):
    __tablename__ = "strategy_versions"
    __table_args__ = (UniqueConstraint("strategy_id", "version", name="uq_strategy_version"),)

    strategy_version_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    strategy_id: Mapped[str] = mapped_column(ForeignKey("strategy_registry.strategy_id"), nullable=False)
    version: Mapped[str] = mapped_column(String(32), nullable=False)
    lifecycle_status: Mapped[str] = mapped_column(String(32), nullable=False, default="DRAFT")
    spec_json: Mapped[dict] = mapped_column(JSON, nullable=False)
    params_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    strategy_frozen_at: Mapped[datetime | None] = mapped_column(UTCDatetime, nullable=True)
    forward_test_start: Mapped[datetime | None] = mapped_column(UTCDatetime, nullable=True)
    approved_by: Mapped[str | None] = mapped_column(String(64), nullable=True)
    approved_at: Mapped[datetime | None] = mapped_column(UTCDatetime, nullable=True)
    created_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)


class ResearchExperiment(Base):
    __tablename__ = "research_experiments"

    experiment_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    hypothesis: Mapped[str] = mapped_column(Text, nullable=False)
    dataset_version_id: Mapped[str] = mapped_column(ForeignKey("dataset_versions.dataset_version_id"), nullable=False)
    config_version_id: Mapped[str] = mapped_column(ForeignKey("config_snapshots.config_version_id"), nullable=False)
    code_version: Mapped[str] = mapped_column(String(64), nullable=False)
    research_as_of: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False)
    data_cutoff: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False)
    hypothesis_created_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="CREATED")
    created_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)


class StrategyTrial(Base):
    __tablename__ = "strategy_trials"

    trial_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    experiment_id: Mapped[str] = mapped_column(ForeignKey("research_experiments.experiment_id"), nullable=False)
    strategy_version_id: Mapped[str] = mapped_column(ForeignKey("strategy_versions.strategy_version_id"), nullable=False)
    params_json: Mapped[dict] = mapped_column(JSON, nullable=False)
    params_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    created_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)


class ExperimentMetric(Base):
    __tablename__ = "experiment_metrics"

    metric_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    trial_id: Mapped[str] = mapped_column(ForeignKey("strategy_trials.trial_id"), nullable=False)
    metric_name: Mapped[str] = mapped_column(String(64), nullable=False)
    metric_value: Mapped[Decimal] = mapped_column(MONEY_TYPE, nullable=False)
    created_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)


class RejectionReason(Base):
    __tablename__ = "rejection_reasons"

    rejection_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    trial_id: Mapped[str | None] = mapped_column(ForeignKey("strategy_trials.trial_id"), nullable=True)
    strategy_version_id: Mapped[str | None] = mapped_column(ForeignKey("strategy_versions.strategy_version_id"), nullable=True)
    stage: Mapped[str] = mapped_column(String(64), nullable=False)
    reason_code: Mapped[str] = mapped_column(String(64), nullable=False)
    reason_detail: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)


class BenchmarkRun(Base):
    __tablename__ = "benchmark_runs"

    benchmark_run_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    benchmark_type: Mapped[str] = mapped_column(String(64), nullable=False)
    symbol: Mapped[str] = mapped_column(String(32), nullable=False)
    dataset_version_id: Mapped[str] = mapped_column(ForeignKey("dataset_versions.dataset_version_id"), nullable=False)
    metrics_json: Mapped[dict] = mapped_column(JSON, nullable=False)
    created_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)


class HoldoutAccessLog(Base):
    __tablename__ = "holdout_access_log"

    access_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    holdout_id: Mapped[str] = mapped_column(String(64), nullable=False)
    actor_role: Mapped[str] = mapped_column(String(32), nullable=False)
    actor_id: Mapped[str] = mapped_column(String(64), nullable=False)
    allowed: Mapped[bool] = mapped_column(Boolean, nullable=False)
    reason: Mapped[str] = mapped_column(Text, nullable=False)
    accessed_at: Mapped[datetime] = mapped_column(UTCDatetime, nullable=False, default=utc_now)
