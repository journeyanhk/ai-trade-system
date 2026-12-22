"""V2.2 策略生命周期状态机与审批边界。"""

from __future__ import annotations

from enum import Enum

from core.security import ActorRole, PermissionGuard


class StrategyLifecycleStatus(str, Enum):
    DRAFT = "DRAFT"
    BACKTESTING = "BACKTESTING"
    VALIDATING = "VALIDATING"
    REJECTED = "REJECTED"
    VERIFIED = "VERIFIED"
    PENDING_APPROVAL = "PENDING_APPROVAL"
    PAPER_APPROVED = "PAPER_APPROVED"
    PAPER_RUNNING = "PAPER_RUNNING"
    PAUSED = "PAUSED"
    RETIRED = "RETIRED"
    ARCHIVED = "ARCHIVED"


ALLOWED_TRANSITIONS: dict[StrategyLifecycleStatus, set[StrategyLifecycleStatus]] = {
    StrategyLifecycleStatus.DRAFT: {StrategyLifecycleStatus.BACKTESTING, StrategyLifecycleStatus.ARCHIVED},
    StrategyLifecycleStatus.BACKTESTING: {StrategyLifecycleStatus.VALIDATING, StrategyLifecycleStatus.REJECTED},
    StrategyLifecycleStatus.VALIDATING: {StrategyLifecycleStatus.VERIFIED, StrategyLifecycleStatus.REJECTED},
    StrategyLifecycleStatus.VERIFIED: {StrategyLifecycleStatus.PENDING_APPROVAL, StrategyLifecycleStatus.REJECTED},
    StrategyLifecycleStatus.PENDING_APPROVAL: {StrategyLifecycleStatus.PAPER_APPROVED, StrategyLifecycleStatus.REJECTED},
    StrategyLifecycleStatus.PAPER_APPROVED: {StrategyLifecycleStatus.PAPER_RUNNING, StrategyLifecycleStatus.PAUSED, StrategyLifecycleStatus.RETIRED},
    StrategyLifecycleStatus.PAPER_RUNNING: {StrategyLifecycleStatus.PAUSED, StrategyLifecycleStatus.RETIRED},
    StrategyLifecycleStatus.PAUSED: {StrategyLifecycleStatus.PAPER_RUNNING, StrategyLifecycleStatus.RETIRED},
    StrategyLifecycleStatus.REJECTED: {StrategyLifecycleStatus.ARCHIVED},
    StrategyLifecycleStatus.RETIRED: {StrategyLifecycleStatus.ARCHIVED},
    StrategyLifecycleStatus.ARCHIVED: set(),
}


def validate_lifecycle_transition(
    current: StrategyLifecycleStatus,
    target: StrategyLifecycleStatus,
    *,
    actor_role: ActorRole,
    is_human_approved: bool = False,
) -> None:
    if target not in ALLOWED_TRANSITIONS.get(current, set()):
        raise ValueError(f"非法的策略状态流转: {current.value} -> {target.value}")
    PermissionGuard.assert_can_promote_strategy(actor_role, target.value)
    if target in {StrategyLifecycleStatus.PAPER_APPROVED, StrategyLifecycleStatus.PAPER_RUNNING}:
        if actor_role != ActorRole.HUMAN_ADMIN or not is_human_approved:
            raise PermissionError(f"策略进入 {target.value} 必须经过人工审批")
