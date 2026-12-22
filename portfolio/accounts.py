"""A/B/C 三隔离模拟账户管理服务。"""

from __future__ import annotations

from decimal import Decimal
from sqlalchemy import select
from sqlalchemy.orm import Session

from core.config_schema import BundleConfig
from core.logging_audit import AuditService
from core.models import PaperAccount, RiskBudgetSnapshot
from core.security import ActorRole
from core.time_utils import shanghai_trading_day, utc_now
from core.types import TraceContext, new_id, quantize_money


class AccountService:
    """管理相互隔离的 A 现货 / B 永续 / C 多策略组合模拟账户。"""

    @staticmethod
    def initialize_isolated_accounts(
        db: Session,
        *,
        config: BundleConfig,
        config_version_id: str,
        trace: TraceContext,
    ) -> list[PaperAccount]:
        """幂等初始化 A/B/C 账户；重复执行不产生重复账户或覆盖现有权益。"""
        now = utc_now()
        shanghai_today = shanghai_trading_day(now)
        total_risk_budget = config.risk.risk_limits.max_total_planned_risk_ratio
        accounts: list[PaperAccount] = []

        for acc_cfg in config.markets.isolated_accounts:
            existing = db.execute(
                select(PaperAccount).where(PaperAccount.account_id == acc_cfg.account_id)
            ).scalar_one_or_none()
            if existing is not None:
                accounts.append(existing)
                continue

            init_eq = quantize_money(acc_cfg.initial_equity_usdt, field_name="initial_equity")
            account = PaperAccount(
                account_id=acc_cfg.account_id,
                name=acc_cfg.name,
                market_type=acc_cfg.market_type,
                initial_equity=init_eq,
                current_equity=init_eq,
                peak_equity=init_eq,
                daily_start_equity=init_eq,
                daily_cutoff_date_shanghai=shanghai_today,
                allow_short=acc_cfg.allow_short,
                default_leverage=acc_cfg.default_leverage,
                margin_mode=acc_cfg.margin_mode,
                is_active=True,
                created_at=now,
                updated_at=now,
            )
            db.add(account)
            db.add(
                RiskBudgetSnapshot(
                    snapshot_id=new_id("rbs"),
                    account_id=acc_cfg.account_id,
                    total_budget_ratio=total_risk_budget,
                    reserved_ratio=Decimal("0"),
                    used_ratio=Decimal("0"),
                    available_ratio=total_risk_budget,
                    created_at=now,
                )
            )
            db.flush()

            acc_trace = TraceContext(
                trace_id=trace.trace_id,
                correlation_id=trace.correlation_id,
                event_id=new_id("evt"),
                account_id=acc_cfg.account_id,
                config_version_id=config_version_id,
            )
            AuditService.append(
                db,
                event_type="ACCOUNT_INIT",
                actor_role=ActorRole.SYSTEM_CORE.value,
                actor_id="system_bootstrap",
                action="INIT_PAPER_ACCOUNT",
                resource_type="paper_account",
                resource_id=acc_cfg.account_id,
                trace=acc_trace,
                detail={
                    "market_type": acc_cfg.market_type,
                    "initial_equity": str(init_eq),
                    "shanghai_date": shanghai_today.isoformat(),
                },
            )
            accounts.append(account)

        return accounts

    @staticmethod
    def list_accounts(db: Session) -> list[PaperAccount]:
        return list(
            db.execute(select(PaperAccount).order_by(PaperAccount.account_id.asc())).scalars().all()
        )

    @staticmethod
    def get_account(db: Session, account_id: str) -> PaperAccount | None:
        return db.execute(
            select(PaperAccount).where(PaperAccount.account_id == account_id)
        ).scalar_one_or_none()
