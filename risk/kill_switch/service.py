"""独立确定性风控 Kill Switch 持久化服务。"""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.orm import Session

from core.logging_audit import AuditService
from core.models import KillSwitchState, RiskEvent
from core.security import ActorRole, PermissionGuard
from core.time_utils import utc_now
from core.types import TraceContext, new_id


class KillSwitchService:
    """持久化全局与各隔离账户的 Kill Switch 熔断状态。"""

    @staticmethod
    def ensure_initialized(db: Session, scopes: list[str] | None = None) -> list[KillSwitchState]:
        target_scopes = scopes or ["GLOBAL", "A_SPOT", "B_PERP", "C_PORTFOLIO"]
        now = utc_now()
        states: list[KillSwitchState] = []
        for scope in target_scopes:
            row = db.execute(
                select(KillSwitchState).where(KillSwitchState.scope == scope)
            ).scalar_one_or_none()
            if row is None:
                row = KillSwitchState(
                    switch_id=new_id("ks"),
                    scope=scope,
                    is_active=False,
                    trigger_level="NORMAL",
                    requires_human_reset=True,
                    updated_at=now,
                )
                db.add(row)
                db.flush()
            states.append(row)
        return states

    @staticmethod
    def trigger(
        db: Session,
        *,
        scope: str,
        trigger_level: str,
        reason: str,
        actor_id: str,
        trace: TraceContext,
    ) -> KillSwitchState:
        row = db.execute(
            select(KillSwitchState).where(KillSwitchState.scope == scope)
        ).scalar_one()
        now = utc_now()
        row.is_active = True
        row.trigger_level = trigger_level
        row.reason = reason
        row.triggered_by = actor_id
        row.triggered_at = now
        row.updated_at = now

        db.add(
            RiskEvent(
                event_id=new_id("revt"),
                account_id=scope,
                event_type="KILL_SWITCH_TRIGGERED",
                severity="CRITICAL",
                message=reason,
                detail_json={"trigger_level": trigger_level, "triggered_by": actor_id},
                created_at=now,
            )
        )
        AuditService.append(
            db,
            event_type="RISK_KILL_SWITCH",
            actor_role=ActorRole.RISK_ENGINE.value,
            actor_id=actor_id,
            action="TRIGGER_KILL_SWITCH",
            resource_type="kill_switch",
            resource_id=scope,
            trace=trace,
            detail={"trigger_level": trigger_level, "reason": reason},
        )
        db.flush()
        return row

    @staticmethod
    def reset(
        db: Session,
        *,
        scope: str,
        actor_role: ActorRole,
        actor_id: str,
        is_human_approved: bool,
        reason: str,
        trace: TraceContext,
    ) -> KillSwitchState:
        PermissionGuard.assert_can_approve_config_or_risk(
            actor_role, is_human_approved=is_human_approved
        )
        row = db.execute(
            select(KillSwitchState).where(KillSwitchState.scope == scope)
        ).scalar_one()
        now = utc_now()
        row.is_active = False
        row.trigger_level = "NORMAL"
        row.reset_approved_by = actor_id
        row.reset_at = now
        row.updated_at = now

        AuditService.append(
            db,
            event_type="RISK_KILL_SWITCH",
            actor_role=actor_role.value,
            actor_id=actor_id,
            action="RESET_KILL_SWITCH",
            resource_type="kill_switch",
            resource_id=scope,
            trace=trace,
            detail={"reason": reason},
        )
        db.flush()
        return row

    @staticmethod
    def is_blocked(db: Session, account_id: str) -> bool:
        """任一必要 Kill Switch 记录缺失或已激活，均默认阻断新增风险。"""
        required = {"GLOBAL", account_id}
        rows = db.execute(
            select(KillSwitchState).where(KillSwitchState.scope.in_(required))
        ).scalars().all()
        found_scopes = {r.scope for r in rows}
        if not required.issubset(found_scopes):
            return True
        return any(r.is_active for r in rows)

    @staticmethod
    def inspect_states(
        db: Session, required_scopes: list[str]
    ) -> tuple[list[str], list[str]]:
        """返回 (缺失的 scope 列表, 已激活熔断的 scope 列表)。"""
        rows = db.execute(
            select(KillSwitchState).where(KillSwitchState.scope.in_(required_scopes))
        ).scalars().all()
        by_scope = {r.scope: r for r in rows}
        missing = [s for s in required_scopes if s not in by_scope]
        active = [s for s in required_scopes if s in by_scope and by_scope[s].is_active]
        return missing, active
