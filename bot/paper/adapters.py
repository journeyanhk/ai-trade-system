"""执行适配器抽象与强制 Paper Only 边界（严禁实盘实现）。"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from decimal import Decimal

from core.settings import LiveTradingForbiddenError


@dataclass(frozen=True)
class PaperOrderIntent:
    account_id: str
    symbol: str
    side: str
    quantity: Decimal
    price: Decimal | None
    strategy_version_id: str
    trace_id: str


class ExecutionAdapter(ABC):
    """统一执行抽象接口；当前 13 个阶段仅允许 Paper 与 Replay 实现。"""

    mode: str = "paper"

    @abstractmethod
    def submit_order(self, intent: PaperOrderIntent) -> dict:
        raise NotImplementedError


class PaperExecutionAdapter(ExecutionAdapter):
    """模拟交易执行适配器占位（完整执行状态机将在 PHASE 10 实现）。"""

    mode = "paper"

    def submit_order(self, intent: PaperOrderIntent) -> dict:
        return {
            "status": "EXECUTION_DISABLED",
            "reason": "PHASE 1.1 尚未启用交易执行系统",
            "mode": self.mode,
            "account_id": intent.account_id,
            "symbol": intent.symbol,
            "trace_id": intent.trace_id,
        }


class HistoricalReplayAdapter(ExecutionAdapter):
    """历史回放执行适配器占位（完整引擎将在 PHASE 6 实现）。"""

    mode = "paper_replay"

    def submit_order(self, intent: PaperOrderIntent) -> dict:
        return {
            "status": "NOT_IMPLEMENTED",
            "reason": "历史回放执行引擎将在 PHASE 6 实现",
            "mode": self.mode,
            "symbol": intent.symbol,
        }


def create_execution_adapter(mode: str) -> ExecutionAdapter:
    normalized = mode.strip().lower()
    if normalized == "paper":
        return PaperExecutionAdapter()
    if normalized == "paper_replay":
        return HistoricalReplayAdapter()
    raise LiveTradingForbiddenError(
        f"禁止创建非模拟执行适配器: mode={mode!r}（系统强制 Paper Only）"
    )
