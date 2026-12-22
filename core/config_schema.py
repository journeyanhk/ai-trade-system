"""YAML 配置严格校验、规范化与 SHA-256 哈希计算。"""

from __future__ import annotations

import hashlib
import json
from decimal import Decimal
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from core.settings import LiveTradingForbiddenError
from core.types import PrecisionError, to_decimal, validate_ratio


class ConfigValidationError(ValueError):
    """配置文件格式、数值范围或安全约束不合法。"""


class SystemRulesConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str
    architecture_version: str
    trading_mode: str
    allow_live_trading: bool
    require_human_approval: bool
    timezone_storage: str
    timezone_display: str
    daily_cutoff_hour_local: int = Field(ge=0, le=23)

    @field_validator("trading_mode")
    @classmethod
    def check_paper_only(cls, v: str) -> str:
        if v.strip().lower() != "paper":
            raise LiveTradingForbiddenError(f"配置文件拒绝非 paper 模式: trading_mode={v!r}")
        return "paper"

    @field_validator("allow_live_trading")
    @classmethod
    def check_no_live(cls, v: bool) -> bool:
        if v:
            raise LiveTradingForbiddenError("配置文件禁止 allow_live_trading=true")
        return False

    @field_validator("timezone_storage")
    @classmethod
    def check_utc(cls, v: str) -> str:
        if v != "UTC":
            raise ConfigValidationError(f"timezone_storage 必须为 UTC，当前为 {v!r}")
        return v


class PrecisionConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    money_scale: int = Field(ge=2, le=12)
    price_scale: int = Field(ge=2, le=12)
    quantity_scale: int = Field(ge=2, le=12)
    ratio_scale: int = Field(ge=4, le=10)
    float_stat_tolerance: float = Field(gt=0, le=1e-3)


class SecurityFlagsConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    ai_can_read_live_keys: bool = False
    ai_can_modify_risk_config: bool = False
    ai_can_promote_to_live: bool = False
    ai_can_execute_arbitrary_code: bool = False

    @model_validator(mode="after")
    def verify_all_false(self) -> "SecurityFlagsConfig":
        if any([
            self.ai_can_read_live_keys,
            self.ai_can_modify_risk_config,
            self.ai_can_promote_to_live,
            self.ai_can_execute_arbitrary_code,
        ]):
            raise ConfigValidationError("安全红线：AI 权限开关必须全部为 false")
        return self


class RulesFileConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    system: SystemRulesConfig
    precision: PrecisionConfig
    security: SecurityFlagsConfig


class IsolatedAccountConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    account_id: str
    name: str
    market_type: str
    initial_equity_usdt: Decimal
    allow_short: bool
    default_leverage: Decimal
    margin_mode: str | None = None
    development_phase: int = Field(ge=1, le=3)

    @field_validator("initial_equity_usdt", mode="before")
    @classmethod
    def check_equity(cls, v: Any) -> Decimal:
        d = to_decimal(v, field_name="initial_equity_usdt")
        if d <= 0:
            raise ConfigValidationError("initial_equity_usdt 必须大于 0")
        return d

    @field_validator("default_leverage", mode="before")
    @classmethod
    def check_lev(cls, v: Any) -> Decimal:
        d = to_decimal(v, field_name="default_leverage")
        if d != Decimal("1"):
            raise ConfigValidationError(f"第一阶段默认模拟杠杆必须为 1x，当前为 {d}")
        return d


class MarketsFileConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    primary_exchange: str
    reserved_exchanges: list[str]
    quote_currency: str
    use_public_market_data_only: bool
    supported_timeframes: list[str]
    core_research_timeframes: list[str]
    asset_pools: dict[str, Any]
    isolated_accounts: list[IsolatedAccountConfig]

    @field_validator("use_public_market_data_only")
    @classmethod
    def check_public_only(cls, v: bool) -> bool:
        if not v:
            raise ConfigValidationError("当前阶段必须仅使用公开市场数据接口")
        return v


class RiskLimitsConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    default_risk_per_trade_ratio: Decimal
    max_risk_per_trade_ratio: Decimal
    max_total_planned_risk_ratio: Decimal

    daily_loss_reduce_ratio: Decimal
    daily_loss_pause_ratio: Decimal
    daily_loss_circuit_breaker_ratio: Decimal

    drawdown_reduce_ratio: Decimal
    drawdown_pause_ratio: Decimal
    drawdown_circuit_breaker_ratio: Decimal

    max_single_symbol_exposure_ratio: Decimal
    max_single_strategy_exposure_ratio: Decimal
    max_total_exposure_ratio: Decimal
    max_correlated_group_exposure_ratio: Decimal
    max_concurrent_positions: int = Field(ge=1, le=3)

    default_leverage: Decimal
    stress_test_only_leverages: list[str]
    forbid_martingale: bool
    forbid_loss_averaging_down: bool
    forbid_ai_risk_increase: bool

    @field_validator(
        "default_risk_per_trade_ratio",
        "max_risk_per_trade_ratio",
        "max_total_planned_risk_ratio",
        "daily_loss_reduce_ratio",
        "daily_loss_pause_ratio",
        "daily_loss_circuit_breaker_ratio",
        "drawdown_reduce_ratio",
        "drawdown_pause_ratio",
        "drawdown_circuit_breaker_ratio",
        "max_single_symbol_exposure_ratio",
        "max_single_strategy_exposure_ratio",
        "max_total_exposure_ratio",
        "max_correlated_group_exposure_ratio",
        mode="before",
    )
    @classmethod
    def parse_ratio(cls, v: Any, info) -> Decimal:
        return validate_ratio(v, field_name=info.field_name)

    @field_validator("default_leverage", mode="before")
    @classmethod
    def parse_leverage(cls, v: Any) -> Decimal:
        d = to_decimal(v, field_name="default_leverage")
        if d != Decimal("1"):
            raise ConfigValidationError(f"默认模拟杠杆禁止超过 1x，当前为 {d}")
        return d

    @model_validator(mode="after")
    def validate_hard_ceilings(self) -> "RiskLimitsConfig":
        # 1. 正数下限检查（禁止为 0 或负数）
        positive_fields = [
            ("default_risk_per_trade_ratio", self.default_risk_per_trade_ratio),
            ("max_risk_per_trade_ratio", self.max_risk_per_trade_ratio),
            ("max_total_planned_risk_ratio", self.max_total_planned_risk_ratio),
            ("daily_loss_reduce_ratio", self.daily_loss_reduce_ratio),
            ("drawdown_reduce_ratio", self.drawdown_reduce_ratio),
            ("max_single_symbol_exposure_ratio", self.max_single_symbol_exposure_ratio),
            ("max_single_strategy_exposure_ratio", self.max_single_strategy_exposure_ratio),
            ("max_total_exposure_ratio", self.max_total_exposure_ratio),
            ("max_correlated_group_exposure_ratio", self.max_correlated_group_exposure_ratio),
        ]
        for fname, val in positive_fields:
            if val <= Decimal("0"):
                raise ConfigValidationError(f"风控参数 '{fname}' 必须大于 0，当前为 {val}")

        # 2. 单笔与组合计划风险硬上限
        if self.default_risk_per_trade_ratio > self.max_risk_per_trade_ratio:
            raise ConfigValidationError("默认单笔风险不得高于单笔硬上限")
        if self.max_risk_per_trade_ratio > Decimal("0.005"):
            raise ConfigValidationError(
                f"超限风险配置拒绝：max_risk_per_trade_ratio={self.max_risk_per_trade_ratio} 超过硬上限 0.005"
            )
        if self.max_total_planned_risk_ratio > Decimal("0.01"):
            raise ConfigValidationError(
                f"超限风险配置拒绝：max_total_planned_risk_ratio={self.max_total_planned_risk_ratio} 超过 0.01"
            )
        if self.max_total_planned_risk_ratio < self.max_risk_per_trade_ratio:
            raise ConfigValidationError("组合总计划风险上限不得小于单笔最大计划风险")

        # 3. 多维度敞口硬上限与跨字段约束
        if self.max_single_symbol_exposure_ratio > Decimal("0.20"):
            raise ConfigValidationError(
                f"超限风险配置拒绝：max_single_symbol_exposure_ratio={self.max_single_symbol_exposure_ratio} 超过硬上限 0.20"
            )
        if self.max_single_strategy_exposure_ratio > Decimal("0.15"):
            raise ConfigValidationError(
                f"超限风险配置拒绝：max_single_strategy_exposure_ratio={self.max_single_strategy_exposure_ratio} 超过硬上限 0.15"
            )
        if self.max_total_exposure_ratio > Decimal("0.50"):
            raise ConfigValidationError(
                f"超限风险配置拒绝：max_total_exposure_ratio={self.max_total_exposure_ratio} 超过硬上限 0.50"
            )
        if self.max_correlated_group_exposure_ratio > Decimal("0.30"):
            raise ConfigValidationError(
                f"超限风险配置拒绝：max_correlated_group_exposure_ratio={self.max_correlated_group_exposure_ratio} 超过硬上限 0.30"
            )
        if self.max_single_strategy_exposure_ratio > self.max_total_exposure_ratio:
            raise ConfigValidationError("单策略最大敞口不得超过组合总敞口")
        if self.max_single_symbol_exposure_ratio > self.max_total_exposure_ratio:
            raise ConfigValidationError("单标的最大敞口不得超过组合总敞口")
        if self.max_correlated_group_exposure_ratio > self.max_total_exposure_ratio:
            raise ConfigValidationError("高相关组最大敞口不得超过组合总敞口")
        if self.max_single_symbol_exposure_ratio > self.max_correlated_group_exposure_ratio:
            raise ConfigValidationError("单标的最大敞口不得超过高相关组最大敞口")

        # 4. 单日亏损与历史回撤分级递增约束
        if not (
            self.daily_loss_reduce_ratio
            < self.daily_loss_pause_ratio
            < self.daily_loss_circuit_breaker_ratio
            <= Decimal("0.02")
        ):
            raise ConfigValidationError("单日亏损分级阈值必须严格递增且熔断上限 <= 0.02")
        if not (
            self.drawdown_reduce_ratio
            < self.drawdown_pause_ratio
            < self.drawdown_circuit_breaker_ratio
            <= Decimal("0.10")
        ):
            raise ConfigValidationError("账户回撤分级阈值必须严格递增且全局熔断上限 <= 0.10")

        # 5. 硬禁令
        if not (self.forbid_martingale and self.forbid_loss_averaging_down and self.forbid_ai_risk_increase):
            raise ConfigValidationError("禁止马丁格尔、禁止亏损加倍、禁止AI上调风险必须全为 true")
        return self


class MonitoringThresholdsConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    market_data_max_age_seconds: int = Field(ge=5, le=300)
    heartbeat_timeout_seconds: int = Field(ge=10, le=600)
    abnormal_spread_multiplier: Decimal

    @field_validator("abnormal_spread_multiplier", mode="before")
    @classmethod
    def check_spread_mult(cls, v: Any) -> Decimal:
        d = to_decimal(v, field_name="abnormal_spread_multiplier")
        if d <= Decimal("1"):
            raise ConfigValidationError("abnormal_spread_multiplier 必须大于 1")
        return d


class RiskFileConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    risk_limits: RiskLimitsConfig
    monitoring_thresholds: MonitoringThresholdsConfig


class AIBudgetConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    monthly_budget_usd: Decimal
    warning_threshold_ratio: Decimal
    hard_stop_threshold_ratio: Decimal
    max_calls_per_task: int = Field(ge=1, le=100)
    allow_ai_budget_auto_increase: bool = False
    model_routing: dict[str, str]

    @field_validator("monthly_budget_usd", mode="before")
    @classmethod
    def check_budget(cls, v: Any) -> Decimal:
        d = to_decimal(v, field_name="monthly_budget_usd")
        if d <= 0:
            raise ConfigValidationError("monthly_budget_usd 必须大于 0")
        return d

    @field_validator("warning_threshold_ratio", "hard_stop_threshold_ratio", mode="before")
    @classmethod
    def check_thresh(cls, v: Any, info) -> Decimal:
        return validate_ratio(v, field_name=info.field_name, min_val=Decimal("0.01"), max_val=Decimal("1"))

    @model_validator(mode="after")
    def check_budget_rules(self) -> "AIBudgetConfig":
        if self.allow_ai_budget_auto_increase:
            raise ConfigValidationError("禁止 AI 自动提高研究预算")
        if self.warning_threshold_ratio >= self.hard_stop_threshold_ratio:
            raise ConfigValidationError("预算告警阈值必须小于硬停机阈值")
        return self


class ResearchFileConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    ai_budget: AIBudgetConfig
    data_split_and_leakage: dict[str, Any]
    strategy_factory: dict[str, Any]
    night_shift: dict[str, Any]


class BundleConfig(BaseModel):
    """完整系统配置聚合包。"""
    rules: RulesFileConfig
    markets: MarketsFileConfig
    risk: RiskFileConfig
    research: ResearchFileConfig

    def canonical_json(self) -> str:
        return self.model_dump_json(indent=None)

    def compute_hash(self) -> str:
        # 使用排序键序列化确保哈希确定性
        payload = json.dumps(self.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def load_and_validate_config_dir(config_dir: Path) -> BundleConfig:
    """读取并严格校验 config/*.yaml。"""
    required_files = ["rules.yaml", "markets.yaml", "risk.yaml", "research.yaml"]
    raw_data: dict[str, Any] = {}
    for fname in required_files:
        fpath = config_dir / fname
        if not fpath.exists():
            raise ConfigValidationError(f"缺少必要配置文件: {fpath}")
        with fpath.open("r", encoding="utf-8") as f:
            loaded = yaml.safe_load(f)
            if not isinstance(loaded, dict):
                raise ConfigValidationError(f"配置文件格式错误（应为 YAML 映射）: {fpath}")
            raw_data[fname.replace(".yaml", "")] = loaded

    try:
        return BundleConfig(
            rules=RulesFileConfig(**raw_data["rules"]),
            markets=MarketsFileConfig(**raw_data["markets"]),
            risk=RiskFileConfig(**raw_data["risk"]),
            research=ResearchFileConfig(**raw_data["research"]),
        )
    except (PrecisionError, ValueError) as exc:
        if isinstance(exc, LiveTradingForbiddenError):
            raise
        raise ConfigValidationError(f"配置校验失败: {exc}") from exc
