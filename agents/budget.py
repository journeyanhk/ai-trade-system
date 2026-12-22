"""AI 研究月度预算账本与 80% / 100% 边界熔断控制。"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from core.config_schema import AIBudgetConfig
from core.models import AIBudgetUsage
from core.time_utils import to_shanghai, utc_now
from core.types import new_id, quantize_money


class AIBudgetExhaustedError(RuntimeError):
    """月度 AI 研究预算已达 100%，停止非必要 AI 任务（不影响交易与风控）。"""


@dataclass(frozen=True)
class BudgetStatus:
    billing_month: str
    spent_usd: Decimal
    monthly_limit_usd: Decimal
    usage_ratio: Decimal
    state: str  # NORMAL | WARNING | HARD_STOP


class AIBudgetService:
    """管理 AI 研究费用预算与调用审计。"""

    @staticmethod
    def current_billing_month() -> str:
        return to_shanghai(utc_now()).strftime("%Y-%m")

    @staticmethod
    def get_monthly_spent(db: Session, billing_month: str | None = None) -> Decimal:
        month = billing_month or AIBudgetService.current_billing_month()
        total = db.execute(
            select(func.coalesce(func.sum(AIBudgetUsage.cost_usd), 0)).where(
                AIBudgetUsage.billing_month == month
            )
        ).scalar_one()
        return quantize_money(str(total), field_name="spent_usd")

    @staticmethod
    def get_status(db: Session, budget_cfg: AIBudgetConfig, billing_month: str | None = None) -> BudgetStatus:
        month = billing_month or AIBudgetService.current_billing_month()
        spent = AIBudgetService.get_monthly_spent(db, month)
        limit = budget_cfg.monthly_budget_usd
        ratio = (spent / limit) if limit > 0 else Decimal("1")

        if ratio >= budget_cfg.hard_stop_threshold_ratio:
            state = "HARD_STOP"
        elif ratio >= budget_cfg.warning_threshold_ratio:
            state = "WARNING"
        else:
            state = "NORMAL"

        return BudgetStatus(
            billing_month=month,
            spent_usd=spent,
            monthly_limit_usd=limit,
            usage_ratio=ratio,
            state=state,
        )

    @staticmethod
    def record_usage(
        db: Session,
        *,
        budget_cfg: AIBudgetConfig,
        task_type: str,
        model_tier: str,
        input_tokens: int,
        output_tokens: int,
        cost_usd: Decimal,
        latency_ms: int,
        outcome: str,
        trace_id: str,
        billing_month: str | None = None,
    ) -> tuple[AIBudgetUsage, BudgetStatus]:
        month = billing_month or AIBudgetService.current_billing_month()
        status_before = AIBudgetService.get_status(db, budget_cfg, month)
        if status_before.state == "HARD_STOP":
            raise AIBudgetExhaustedError(
                f"月度 AI 预算已耗尽 ({status_before.spent_usd}/{status_before.monthly_limit_usd} USD)，禁止非必要 AI 调用"
            )

        cost = quantize_money(cost_usd, field_name="cost_usd")
        row = AIBudgetUsage(
            usage_id=new_id("aiu"),
            billing_month=month,
            task_type=task_type,
            model_tier=model_tier,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            cost_usd=cost,
            latency_ms=latency_ms,
            outcome=outcome,
            trace_id=trace_id,
            created_at=utc_now(),
        )
        db.add(row)
        db.flush()
        status_after = AIBudgetService.get_status(db, budget_cfg, month)
        return row, status_after
