"""PHASE 3 统一 AI 网关：模型路由、单任务调用上限防死循环、原子预算预占/结算/释放与可追溯审计。"""

from __future__ import annotations

import hashlib
import threading
import time
from dataclasses import dataclass
from decimal import Decimal
from typing import Callable, Protocol

from sqlalchemy.orm import Session

from agents.budget import AIBudgetExhaustedError, AIBudgetService, BudgetStatus
from core.config_schema import AIBudgetConfig
from core.types import quantize_money


class AILoopLimitExceededError(RuntimeError):
    """单任务 AI 调用次数超过 max_calls_per_task 上限，防止无限循环调用。"""


@dataclass(frozen=True)
class ProviderResponse:
    content: str
    input_tokens: int
    output_tokens: int
    actual_cost_usd: Decimal
    latency_ms: int
    provider_name: str = "offline_mock"


class LLMProvider(Protocol):
    def invoke(
        self,
        *,
        model_tier: str,
        system_prompt: str,
        user_prompt: str,
        max_tokens: int,
    ) -> ProviderResponse: ...


class OfflineMockProvider:
    """确定性离线 Mock 模型提供方（默认无任何真实外部 API 调用，不读取真实密钥）。"""

    def __init__(
        self,
        handler: Callable[[str, str, str, int], ProviderResponse] | None = None,
        *,
        default_cost_usd: Decimal = Decimal("0.01"),
    ) -> None:
        self._handler = handler
        self._default_cost = quantize_money(default_cost_usd, field_name="default_cost_usd")
        self.calls: list[dict[str, str | int]] = []

    def invoke(
        self,
        *,
        model_tier: str,
        system_prompt: str,
        user_prompt: str,
        max_tokens: int,
    ) -> ProviderResponse:
        self.calls.append(
            {
                "model_tier": model_tier,
                "system_prompt": system_prompt,
                "user_prompt": user_prompt,
                "max_tokens": max_tokens,
            }
        )
        if self._handler is not None:
            return self._handler(model_tier, system_prompt, user_prompt, max_tokens)
        return ProviderResponse(
            content=f'{{"summary":"offline_mock:{model_tier}","hypotheses":[]}}',
            input_tokens=max(1, len(user_prompt) // 4),
            output_tokens=16,
            actual_cost_usd=self._default_cost,
            latency_ms=5,
            provider_name="offline_mock",
        )


@dataclass(frozen=True)
class GatewayCallResult:
    trace_id: str
    task_type: str
    model_tier: str
    provider_name: str
    reservation_id: str
    usage_id: str
    content: str
    content_sha256: str
    input_tokens: int
    output_tokens: int
    cost_usd: Decimal
    latency_ms: int
    budget_state: str
    budget_warning: bool
    outcome: str


class AIGateway:
    """受控研究 AI 网关：任何 LLM 调用必须经过预算预占、路由、循环保护与真实结算。"""

    def __init__(
        self,
        *,
        provider: LLMProvider,
        budget_cfg: AIBudgetConfig,
    ) -> None:
        if budget_cfg.allow_ai_budget_auto_increase:
            raise ValueError("严禁启用 allow_ai_budget_auto_increase")
        self.provider = provider
        self.budget_cfg = budget_cfg
        self._lock = threading.Lock()
        self._task_call_counts: dict[str, int] = {}

    def resolve_model_tier(self, task_type: str) -> str:
        """按已批准 config.research.ai_budget.model_routing 决定模型层级。"""
        routing = self.budget_cfg.model_routing
        if task_type in routing:
            return routing[task_type]
        key_map = {
            "market_hunter_scan": "simple_task",
            "market_hunter_synthesis": "complex_research",
            "strategy_verification": "independent_verification",
        }
        mapped = key_map.get(task_type, "simple_task")
        return routing.get(mapped, "low_cost_fast")

    def call(
        self,
        db: Session,
        *,
        task_type: str,
        trace_id: str,
        system_prompt: str,
        user_prompt: str,
        estimated_cost_usd: Decimal,
        max_tokens: int = 1024,
        billing_month: str | None = None,
    ) -> GatewayCallResult:
        with self._lock:
            used = self._task_call_counts.get(trace_id, 0)
            if used >= self.budget_cfg.max_calls_per_task:
                raise AILoopLimitExceededError(
                    f"任务 {trace_id!r} AI 调用次数已达上限 max_calls_per_task={self.budget_cfg.max_calls_per_task}"
                )
            self._task_call_counts[trace_id] = used + 1

        model_tier = self.resolve_model_tier(task_type)
        # 1. 原子预算预占（失败直接抛 AIBudgetExhaustedError，不触发任何模型调用）
        res, st_after_res = AIBudgetService.reserve_budget(
            db,
            budget_cfg=self.budget_cfg,
            task_type=task_type,
            model_tier=model_tier,
            estimated_cost_usd=estimated_cost_usd,
            trace_id=trace_id,
            billing_month=billing_month,
        )
        t_start = time.monotonic()
        try:
            resp = self.provider.invoke(
                model_tier=model_tier,
                system_prompt=system_prompt,
                user_prompt=user_prompt,
                max_tokens=max_tokens,
            )
        except Exception:
            # 2a. 模型调用失败（未产生可结算账单）释放预占
            AIBudgetService.release_reservation(
                db,
                budget_cfg=self.budget_cfg,
                reservation_id=res.reservation_id,
            )
            raise

        latency_ms = resp.latency_ms if resp.latency_ms >= 0 else int((time.monotonic() - t_start) * 1000)
        # 2b. 如实结算实际费用
        usage, st_after = AIBudgetService.settle_reservation(
            db,
            budget_cfg=self.budget_cfg,
            reservation_id=res.reservation_id,
            actual_cost_usd=resp.actual_cost_usd,
            input_tokens=resp.input_tokens,
            output_tokens=resp.output_tokens,
            latency_ms=latency_ms,
            outcome="SUCCESS",
        )
        digest = hashlib.sha256(resp.content.encode("utf-8")).hexdigest()
        return GatewayCallResult(
            trace_id=trace_id,
            task_type=task_type,
            model_tier=model_tier,
            provider_name=resp.provider_name,
            reservation_id=res.reservation_id,
            usage_id=usage.usage_id,
            content=resp.content,
            content_sha256=digest,
            input_tokens=resp.input_tokens,
            output_tokens=resp.output_tokens,
            cost_usd=usage.cost_usd,
            latency_ms=latency_ms,
            budget_state=st_after.state,
            budget_warning=(st_after.state in {"WARNING", "HARD_STOP"} or st_after_res.state == "WARNING"),
            outcome="SUCCESS",
        )

    def get_budget_status(self, db: Session, billing_month: str | None = None) -> BudgetStatus:
        return AIBudgetService.get_status(db, self.budget_cfg, billing_month=billing_month)
