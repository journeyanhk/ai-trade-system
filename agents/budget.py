"""AI 研究月度预算账本：统一月锁顺序、空月份并发保护、BILLING_UNKNOWN 保留与幂等预占 (P1-01 / TD-02 / P3-P0-03)。"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from core.config_schema import AIBudgetConfig
from core.models import AIBudgetMonthLock, AIBudgetReservation, AIBudgetUsage
from core.time_utils import to_shanghai, utc_now
from core.types import new_id, quantize_money


class AIBudgetExhaustedError(RuntimeError):
    """月度 AI 研究预算不足或已达 100%，停止非必要 AI 任务（不影响交易与风控）。"""


class AIBudgetStateError(ValueError):
    """重复结算、非法状态、BILLING_UNKNOWN 误释放或非法金额。"""


class AIBudgetConflictError(ValueError):
    """同一 idempotency_key 对应不同请求语义（request_digest 冲突）。"""


class AIBudgetDuplicateDispatchError(RuntimeError):
    """同一 idempotency_key 已占用或已释放，禁止直接复用派发。"""


@dataclass(frozen=True)
class BudgetStatus:
    billing_month: str
    spent_usd: Decimal
    reserved_usd: Decimal
    remaining_usd: Decimal
    monthly_limit_usd: Decimal
    usage_ratio: Decimal
    state: str  # NORMAL | WARNING | HARD_STOP


def _validate_non_negative_amount(amount: Decimal, *, field_name: str, allow_zero: bool = False) -> Decimal:
    q = quantize_money(amount, field_name=field_name)
    if allow_zero:
        if q < Decimal("0"):
            raise AIBudgetStateError(f"{field_name} 不能为负数: {q}")
    else:
        if q <= Decimal("0"):
            raise AIBudgetStateError(f"{field_name} 必须大于 0: {q}")
    return q


def _lock_month_row(db: Session, month: str) -> None:
    """P3-P0-03: 统一锁顺序第一步 —— 确保并锁定当月 ai_budget_month_locks 单行。"""
    dialect = db.bind.dialect.name if db.bind is not None else "sqlite"
    if dialect == "postgresql":
        from sqlalchemy.dialects.postgresql import insert as pg_insert

        db.execute(
            pg_insert(AIBudgetMonthLock)
            .values(billing_month=month, created_at=utc_now())
            .on_conflict_do_nothing(index_elements=["billing_month"])
        )
        db.execute(
            select(AIBudgetMonthLock)
            .where(AIBudgetMonthLock.billing_month == month)
            .with_for_update()
        ).scalar_one()
    elif dialect == "sqlite":
        from sqlalchemy.dialects.sqlite import insert as sqlite_insert

        db.execute(
            sqlite_insert(AIBudgetMonthLock)
            .values(billing_month=month, created_at=utc_now())
            .on_conflict_do_nothing(index_elements=["billing_month"])
        )
    else:
        existing_lock = db.execute(
            select(AIBudgetMonthLock).where(AIBudgetMonthLock.billing_month == month)
        ).scalar_one_or_none()
        if existing_lock is None:
            db.add(AIBudgetMonthLock(billing_month=month, created_at=utc_now()))
            db.flush()


class AIBudgetService:
    """管理 AI 研究费用预算预占、真实结算、未知账单保留、释放与调用审计。"""

    @staticmethod
    def billing_month_for(dt_utc: datetime | None = None) -> str:
        return to_shanghai(dt_utc or utc_now()).strftime("%Y-%m")

    @staticmethod
    def current_billing_month() -> str:
        return AIBudgetService.billing_month_for()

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
    def get_monthly_reserved(db: Session, billing_month: str | None = None) -> Decimal:
        month = billing_month or AIBudgetService.current_billing_month()
        total = db.execute(
            select(func.coalesce(func.sum(AIBudgetReservation.estimated_cost_usd), 0)).where(
                AIBudgetReservation.billing_month == month,
                AIBudgetReservation.status.in_(("RESERVED", "BILLING_UNKNOWN")),
            )
        ).scalar_one()
        return quantize_money(str(total), field_name="reserved_usd")

    @staticmethod
    def get_status(
        db: Session,
        budget_cfg: AIBudgetConfig,
        billing_month: str | None = None,
    ) -> BudgetStatus:
        month = billing_month or AIBudgetService.current_billing_month()
        spent = AIBudgetService.get_monthly_spent(db, month)
        reserved = AIBudgetService.get_monthly_reserved(db, month)
        limit = budget_cfg.monthly_budget_usd
        committed = spent + reserved
        remaining = max(Decimal("0"), quantize_money(limit - committed, field_name="remaining_usd"))
        ratio = (committed / limit) if limit > 0 else Decimal("1")

        if ratio >= budget_cfg.hard_stop_threshold_ratio:
            state = "HARD_STOP"
        elif ratio >= budget_cfg.warning_threshold_ratio:
            state = "WARNING"
        else:
            state = "NORMAL"

        return BudgetStatus(
            billing_month=month,
            spent_usd=spent,
            reserved_usd=reserved,
            remaining_usd=remaining,
            monthly_limit_usd=limit,
            usage_ratio=ratio,
            state=state,
        )

    @staticmethod
    def get_reservation_by_idempotency_key(db: Session, idempotency_key: str) -> AIBudgetReservation | None:
        return db.execute(
            select(AIBudgetReservation).where(AIBudgetReservation.idempotency_key == idempotency_key)
        ).scalar_one_or_none()

    @staticmethod
    def reserve_budget(
        db: Session,
        *,
        budget_cfg: AIBudgetConfig,
        task_type: str,
        model_tier: str,
        estimated_cost_usd: Decimal,
        trace_id: str,
        billing_month: str | None = None,
        idempotency_key: str | None = None,
        request_digest: str | None = None,
    ) -> tuple[AIBudgetReservation, BudgetStatus]:
        est = _validate_non_negative_amount(estimated_cost_usd, field_name="estimated_cost_usd")
        month = billing_month or AIBudgetService.current_billing_month()

        _lock_month_row(db, month)

        if idempotency_key is not None:
            existing = AIBudgetService.get_reservation_by_idempotency_key(db, idempotency_key)
            if existing is not None:
                if request_digest is not None and existing.request_digest is not None and existing.request_digest != request_digest:
                    raise AIBudgetConflictError(
                        f"idempotency_key={idempotency_key!r} 请求语义冲突: existing={existing.request_digest[:12]} != new={request_digest[:12]}"
                    )
                raise AIBudgetDuplicateDispatchError(
                    f"idempotency_key={idempotency_key!r} 已存在 (status={existing.status})，禁止重复派发或复用已释放预占"
                )

        st = AIBudgetService.get_status(db, budget_cfg, month)
        if st.state == "HARD_STOP" or est > st.remaining_usd:
            raise AIBudgetExhaustedError(
                f"月度 AI 预算不足 ({month}): 剩余 {st.remaining_usd} USD, 申请 {est} USD"
            )

        now = utc_now()
        res = AIBudgetReservation(
            reservation_id=new_id("aires"),
            billing_month=month,
            task_type=task_type,
            model_tier=model_tier,
            estimated_cost_usd=est,
            status="RESERVED",
            trace_id=trace_id,
            idempotency_key=idempotency_key,
            request_digest=request_digest,
            created_at=now,
            updated_at=now,
        )
        db.add(res)
        db.flush()
        return res, AIBudgetService.get_status(db, budget_cfg, month)

    @staticmethod
    def _load_locked_reservation(db: Session, reservation_id: str) -> AIBudgetReservation:
        month = db.execute(
            select(AIBudgetReservation.billing_month).where(AIBudgetReservation.reservation_id == reservation_id)
        ).scalar_one_or_none()
        if month is None:
            raise AIBudgetStateError(f"预算预占不存在: {reservation_id}")
        _lock_month_row(db, month)
        stmt = select(AIBudgetReservation).where(AIBudgetReservation.reservation_id == reservation_id)
        if db.bind is not None and db.bind.dialect.name == "postgresql":
            stmt = stmt.with_for_update()
        res = db.execute(stmt).scalar_one_or_none()
        if res is None:
            raise AIBudgetStateError(f"预算预占不存在: {reservation_id}")
        return res

    @staticmethod
    def _settle_locked_reservation(
        db: Session,
        *,
        budget_cfg: AIBudgetConfig,
        res: AIBudgetReservation,
        actual_cost_usd: Decimal,
        input_tokens: int,
        output_tokens: int,
        latency_ms: int,
        outcome: str,
    ) -> tuple[AIBudgetUsage, BudgetStatus]:
        actual = _validate_non_negative_amount(actual_cost_usd, field_name="actual_cost_usd", allow_zero=True)
        if input_tokens < 0 or output_tokens < 0 or latency_ms < 0:
            raise AIBudgetStateError("token 数量与耗时不能为负数")
        res.status = "SETTLED"
        res.updated_at = utc_now()
        usage = AIBudgetUsage(
            usage_id=new_id("aiu"),
            reservation_id=res.reservation_id,
            billing_month=res.billing_month,
            task_type=res.task_type,
            model_tier=res.model_tier,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            cost_usd=actual,
            latency_ms=latency_ms,
            outcome=outcome,
            trace_id=res.trace_id,
            created_at=utc_now(),
        )
        db.add(usage)
        db.flush()
        return usage, AIBudgetService.get_status(db, budget_cfg, res.billing_month)

    @staticmethod
    def settle_reservation(
        db: Session,
        *,
        budget_cfg: AIBudgetConfig,
        reservation_id: str,
        actual_cost_usd: Decimal,
        input_tokens: int,
        output_tokens: int,
        latency_ms: int,
        outcome: str,
    ) -> tuple[AIBudgetUsage, BudgetStatus]:
        res = AIBudgetService._load_locked_reservation(db, reservation_id)
        if res.status != "RESERVED":
            raise AIBudgetStateError(
                f"禁止重复结算或非 RESERVED 状态结算 (仅 RESERVED 状态允许普通结算): {reservation_id} (status={res.status})"
            )
        return AIBudgetService._settle_locked_reservation(
            db,
            budget_cfg=budget_cfg,
            res=res,
            actual_cost_usd=actual_cost_usd,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            latency_ms=latency_ms,
            outcome=outcome,
        )

    @staticmethod
    def mark_billing_unknown(
        db: Session,
        *,
        budget_cfg: AIBudgetConfig,
        reservation_id: str,
    ) -> BudgetStatus:
        res = AIBudgetService._load_locked_reservation(db, reservation_id)
        if res.status != "RESERVED":
            raise AIBudgetStateError(f"仅 RESERVED 状态可标记 BILLING_UNKNOWN: {reservation_id} (status={res.status})")
        res.status = "BILLING_UNKNOWN"
        res.updated_at = utc_now()
        db.flush()
        return AIBudgetService.get_status(db, budget_cfg, res.billing_month)

    @staticmethod
    def reconcile_unknown_reservation(
        db: Session,
        *,
        budget_cfg: AIBudgetConfig,
        reservation_id: str,
        actor_role: Any,
        confirmed_billed: bool,
        actual_cost_usd: Decimal | None = None,
        input_tokens: int = 0,
        output_tokens: int = 0,
        latency_ms: int = 0,
    ) -> BudgetStatus:
        """A5 / R4-C: 仅允许受信任管理角色对 BILLING_UNKNOWN 预占执行正式对账结算或释放。"""
        from core.security import ActorRole, SecurityViolationError

        if actor_role not in {ActorRole.SYSTEM_CORE, ActorRole.HUMAN_ADMIN}:
            raise SecurityViolationError(
                f"无权对 BILLING_UNKNOWN 预占执行对账操作: role={actor_role!r}"
            )
        res = AIBudgetService._load_locked_reservation(db, reservation_id)
        if res.status != "BILLING_UNKNOWN":
            raise AIBudgetStateError(
                f"仅 BILLING_UNKNOWN 状态可执行对账: {reservation_id} (status={res.status})"
            )
        if confirmed_billed:
            if actual_cost_usd is None:
                raise AIBudgetStateError("确认已收费时必须显式提供 actual_cost_usd，禁止默认 0")
            _, st = AIBudgetService._settle_locked_reservation(
                db,
                budget_cfg=budget_cfg,
                res=res,
                actual_cost_usd=actual_cost_usd,
                input_tokens=input_tokens,
                output_tokens=output_tokens,
                latency_ms=latency_ms,
                outcome="RECONCILED_BILLED",
            )
            return st
        res.status = "RELEASED"
        res.updated_at = utc_now()
        db.flush()
        return AIBudgetService.get_status(db, budget_cfg, res.billing_month)

    @staticmethod
    def release_reservation(
        db: Session,
        *,
        budget_cfg: AIBudgetConfig,
        reservation_id: str,
    ) -> BudgetStatus:
        """R4-C: 普通释放入口仅允许释放 RESERVED 预占；严禁通过公开布尔参数释放 BILLING_UNKNOWN。"""
        res = AIBudgetService._load_locked_reservation(db, reservation_id)
        if res.status != "RESERVED":
            raise AIBudgetStateError(f"仅 RESERVED 状态可释放: {reservation_id} (status={res.status})")
        res.status = "RELEASED"
        res.updated_at = utc_now()
        db.flush()
        return AIBudgetService.get_status(db, budget_cfg, res.billing_month)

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
        cost = _validate_non_negative_amount(cost_usd, field_name="cost_usd")
        month = billing_month or AIBudgetService.current_billing_month()
        _lock_month_row(db, month)
        status_before = AIBudgetService.get_status(db, budget_cfg, month)
        if status_before.state == "HARD_STOP":
            raise AIBudgetExhaustedError(
                f"月度 AI 预算已耗尽 ({status_before.spent_usd}/{status_before.monthly_limit_usd} USD)，禁止非必要 AI 调用"
            )
        row = AIBudgetUsage(
            usage_id=new_id("aiu"),
            reservation_id=None,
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
        return row, AIBudgetService.get_status(db, budget_cfg, month)
