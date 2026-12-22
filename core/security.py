"""权限模型、四类数据区域防泄漏守卫与 Paper Only 硬限制 (P1-06)。"""

from __future__ import annotations

from enum import Enum

from sqlalchemy.orm import Session

from core.models import HoldoutAccessLog
from core.settings import LiveTradingForbiddenError
from core.time_utils import utc_now
from core.types import new_id


class SecurityViolationError(PermissionError):
    """越权访问、未授权修改或安全策略违规。"""


class ActorRole(str, Enum):
    SYSTEM_CORE = "SYSTEM_CORE"
    RISK_ENGINE = "RISK_ENGINE"
    EXECUTION_BOT = "EXECUTION_BOT"
    VALIDATION_RUNNER = "VALIDATION_RUNNER"  # 确定性受控验证执行器（可读取封存原始数据）
    HUNTER_AGENT = "HUNTER_AGENT"
    STRATEGIST_AGENT = "STRATEGIST_AGENT"
    VERIFIER_AGENT = "VERIFIER_AGENT"        # AI 审查 Agent（仅可读聚合审查报告，禁止读封存原始数据）
    ANALYST_AGENT = "ANALYST_AGENT"
    HUMAN_ADMIN = "HUMAN_ADMIN"


class DataZone(str, Enum):
    HISTORICAL_RESEARCH = "Historical Research"
    SEALED_HOLDOUT = "Sealed Holdout"
    LIVE_OBSERVATION = "Live Observation"
    FORWARD_VALIDATION = "Forward Validation"


class DataAccessScope(str, Enum):
    RAW_DATASET = "RAW_DATASET"
    AGGREGATED_REVIEW_REPORT = "AGGREGATED_REVIEW_REPORT"


# 明确禁止研究类 Agent 读取任何形式的封存测试区数据
_AGENT_FORBIDDEN_ZONES: dict[ActorRole, set[DataZone]] = {
    ActorRole.HUNTER_AGENT: {DataZone.SEALED_HOLDOUT},
    ActorRole.STRATEGIST_AGENT: {DataZone.SEALED_HOLDOUT},
    ActorRole.ANALYST_AGENT: {DataZone.SEALED_HOLDOUT},
}

# 允许读取 Sealed Holdout 原始数据集的受控角色（AI Verifier 不在此列）
_HOLDOUT_RAW_ALLOWED_ROLES: set[ActorRole] = {
    ActorRole.VALIDATION_RUNNER,
    ActorRole.HUMAN_ADMIN,
    ActorRole.SYSTEM_CORE,
}

# 允许读取 Sealed Holdout 聚合审查报告的角色
_HOLDOUT_REPORT_ALLOWED_ROLES: set[ActorRole] = _HOLDOUT_RAW_ALLOWED_ROLES | {
    ActorRole.VERIFIER_AGENT,
}

_AI_ROLES: set[ActorRole] = {
    ActorRole.HUNTER_AGENT,
    ActorRole.STRATEGIST_AGENT,
    ActorRole.VERIFIER_AGENT,
    ActorRole.ANALYST_AGENT,
}


class PermissionGuard:
    """系统权限与防泄漏边界守卫。"""

    @staticmethod
    def assert_paper_only(trading_mode: str, allow_live: bool = False) -> None:
        if trading_mode.strip().lower() != "paper" or allow_live:
            raise LiveTradingForbiddenError(
                f"禁止启用实盘交易！当前仅允许 paper 模式 (mode={trading_mode!r}, allow_live={allow_live})"
            )

    @staticmethod
    def assert_data_zone_access(
        role: ActorRole,
        zone: DataZone,
        scope: DataAccessScope = DataAccessScope.RAW_DATASET,
    ) -> None:
        forbidden = _AGENT_FORBIDDEN_ZONES.get(role, set())
        if zone in forbidden:
            raise SecurityViolationError(
                f"数据防泄漏拦截：角色 {role.value} 禁止访问 {zone.value} 数据区域"
            )
        if zone == DataZone.SEALED_HOLDOUT:
            if scope == DataAccessScope.RAW_DATASET and role not in _HOLDOUT_RAW_ALLOWED_ROLES:
                raise SecurityViolationError(
                    f"数据防泄漏拦截：角色 {role.value} 禁止自由读取 {zone.value} 原始测试集"
                )
            if scope == DataAccessScope.AGGREGATED_REVIEW_REPORT and role not in _HOLDOUT_REPORT_ALLOWED_ROLES:
                raise SecurityViolationError(
                    f"角色 {role.value} 无权访问 {zone.value} 审查报告"
                )

    @staticmethod
    def check_and_audit_holdout_access(
        db: Session | None = None,
        *,
        db_mgr=None,
        holdout_id: str,
        role: ActorRole,
        actor_id: str,
        scope: DataAccessScope,
    ) -> None:
        """校验封存区访问权限；拒绝访问事件通过独立短事务持久化，确保不随外层业务回滚而丢失。"""
        allowed = True
        reason = f"allowed:{scope.value}"
        try:
            PermissionGuard.assert_data_zone_access(role, DataZone.SEALED_HOLDOUT, scope)
        except SecurityViolationError as exc:
            reason = str(exc)
            log_row = HoldoutAccessLog(
                access_id=new_id("hal"),
                holdout_id=holdout_id,
                actor_role=role.value,
                actor_id=actor_id,
                allowed=False,
                reason=reason,
                accessed_at=utc_now(),
            )
            if db_mgr is not None:
                with db_mgr.session(immediate=True) as audit_db:
                    audit_db.add(log_row)
            elif db is not None:
                db.add(log_row)
                db.flush()
            raise

        ok_row = HoldoutAccessLog(
            access_id=new_id("hal"),
            holdout_id=holdout_id,
            actor_role=role.value,
            actor_id=actor_id,
            allowed=allowed,
            reason=reason,
            accessed_at=utc_now(),
        )
        if db_mgr is not None:
            with db_mgr.session(immediate=True) as audit_db:
                audit_db.add(ok_row)
        elif db is not None:
            db.add(ok_row)
            db.flush()

    @staticmethod
    def assert_can_approve_config_or_risk(role: ActorRole, *, is_human_approved: bool) -> None:
        if role in _AI_ROLES:
            raise SecurityViolationError(
                f"权限拦截：AI 角色 {role.value} 严禁修改或批准风控/系统配置"
            )
        if role != ActorRole.HUMAN_ADMIN or not is_human_approved:
            raise SecurityViolationError(
                f"未授权修改拒绝：角色 {role.value} 缺少人工审批权限 (human_approved={is_human_approved})"
            )

    @staticmethod
    def assert_can_promote_strategy(role: ActorRole, target_status: str) -> None:
        if role in _AI_ROLES and target_status in {"PAPER_APPROVED", "PAPER_RUNNING", "LIVE"}:
            raise SecurityViolationError(
                f"权限拦截：AI 角色 {role.value} 不得将策略直接升级为 {target_status}"
            )
        if target_status == "LIVE":
            raise LiveTradingForbiddenError("当前系统禁止任何角色将策略升级为实盘状态")
