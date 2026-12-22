"""权限模型、数据区域防泄漏守卫与 Paper Only 硬限制。"""

from __future__ import annotations

from enum import Enum

from core.settings import LiveTradingForbiddenError


class SecurityViolationError(PermissionError):
    """越权访问、未授权修改或安全策略违规。"""


class ActorRole(str, Enum):
    SYSTEM_CORE = "SYSTEM_CORE"
    RISK_ENGINE = "RISK_ENGINE"
    EXECUTION_BOT = "EXECUTION_BOT"
    HUNTER_AGENT = "HUNTER_AGENT"
    STRATEGIST_AGENT = "STRATEGIST_AGENT"
    VERIFIER_AGENT = "VERIFIER_AGENT"
    ANALYST_AGENT = "ANALYST_AGENT"
    HUMAN_ADMIN = "HUMAN_ADMIN"


class DataZone(str, Enum):
    HISTORICAL_RESEARCH = "Historical Research"
    SEALED_HOLDOUT = "Sealed Holdout"
    LIVE_OBSERVATION = "Live Observation"
    FORWARD_VALIDATION = "Forward Validation"


# 明确禁止研究类 Agent 读取封存测试区数据
_AGENT_FORBIDDEN_ZONES: dict[ActorRole, set[DataZone]] = {
    ActorRole.HUNTER_AGENT: {DataZone.SEALED_HOLDOUT},
    ActorRole.STRATEGIST_AGENT: {DataZone.SEALED_HOLDOUT},
    ActorRole.ANALYST_AGENT: {DataZone.SEALED_HOLDOUT},
}

# 允许读取封存验证数据的独立角色（仅限独立验证器与人工管理员）
_HOLDOUT_ALLOWED_ROLES: set[ActorRole] = {
    ActorRole.VERIFIER_AGENT,
    ActorRole.HUMAN_ADMIN,
    ActorRole.SYSTEM_CORE,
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
    def assert_data_zone_access(role: ActorRole, zone: DataZone) -> None:
        forbidden = _AGENT_FORBIDDEN_ZONES.get(role, set())
        if zone in forbidden:
            raise SecurityViolationError(
                f"数据防泄漏拦截：角色 {role.value} 禁止访问 {zone.value} 数据区域"
            )
        if zone == DataZone.SEALED_HOLDOUT and role not in _HOLDOUT_ALLOWED_ROLES:
            raise SecurityViolationError(
                f"角色 {role.value} 无权访问封存测试数据 ({zone.value})"
            )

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
