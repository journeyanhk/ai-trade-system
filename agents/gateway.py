"""PHASE 3 统一 AI 网关：独立三段式事务（不持锁等待网络）、BILLING_UNKNOWN 保留、幂等键与循环上限保护。"""

from __future__ import annotations

import hashlib
import json
import threading
import time
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Callable, Protocol

from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from agents.budget import (
    AIBudgetConflictError,
    AIBudgetDuplicateDispatchError,
    AIBudgetExhaustedError,
    AIBudgetService,
    BudgetStatus,
)
from core.config_schema import AIBudgetConfig
from core.types import quantize_money


def compute_request_digest(
    *,
    task_type: str,
    logical_task_id: str,
    model_tier: str,
    max_tokens: int,
    system_prompt: str,
    user_prompt: str,
) -> str:
    payload = {
        "task_type": task_type,
        "logical_task_id": logical_task_id,
        "model_tier": model_tier,
        "max_tokens": max_tokens,
        "system_prompt": system_prompt,
        "user_prompt": user_prompt,
    }
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


class AILoopLimitExceededError(RuntimeError):
    """单任务 AI 调用次数超过 max_calls_per_task 上限，防止无限循环调用。"""


class ProviderBillingUnknownError(RuntimeError):
    """Provider 调用结果未知，可能已产生计费；严禁无条件释放预占或静默重复调用。"""


class ProviderFailedBeforeDispatchError(RuntimeError):
    """Provider 调用在发送前明确失败（CONFIRMED_NOT_BILLED），允许安全释放预占。"""


class DuplicateIdempotentCallError(RuntimeError):
    """相同 idempotency_key 已处于 RESERVED / BILLING_UNKNOWN / SETTLED 状态，禁止重复计费调用。"""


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
    """受控研究 AI 网关：支持 session_factory 三段式独立事务，严禁持月份锁等待外部模型调用。"""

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

    def _consume_task_quota(self, logical_task_id: str) -> None:
        with self._lock:
            used = self._task_call_counts.get(logical_task_id, 0)
            if used >= self.budget_cfg.max_calls_per_task:
                raise AILoopLimitExceededError(
                    f"任务 {logical_task_id!r} AI 调用次数已达上限 max_calls_per_task={self.budget_cfg.max_calls_per_task}"
                )
            self._task_call_counts[logical_task_id] = used + 1

    def call_with_isolated_tx(
        self,
        session_factory: Callable[[], Any],
        *,
        task_type: str,
        trace_id: str,
        system_prompt: str,
        user_prompt: str,
        estimated_cost_usd: Decimal,
        max_tokens: int = 1024,
        billing_month: str | None = None,
        idempotency_key: str | None = None,
        logical_task_id: str | None = None,
    ) -> GatewayCallResult:
        """P3-P0-03 / P3-R1-P0-A / R3-A3 三段式独立事务调用：以 logical_task_id（独立于 trace_id）作为幂等与配额归属。"""
        eff_task_id = logical_task_id or trace_id
        self._consume_task_quota(eff_task_id)
        model_tier = self.resolve_model_tier(task_type)
        req_digest = compute_request_digest(
            task_type=task_type,
            logical_task_id=eff_task_id,
            model_tier=model_tier,
            max_tokens=max_tokens,
            system_prompt=system_prompt,
            user_prompt=user_prompt,
        )

        try:
            with session_factory() as db1:
                res, st_after_res = AIBudgetService.reserve_budget(
                    db1,
                    budget_cfg=self.budget_cfg,
                    task_type=task_type,
                    model_tier=model_tier,
                    estimated_cost_usd=estimated_cost_usd,
                    trace_id=trace_id,
                    billing_month=billing_month,
                    idempotency_key=idempotency_key,
                    request_digest=req_digest,
                )
                res_id = res.reservation_id
                warn_on_res = st_after_res.state == "WARNING"
        except AIBudgetDuplicateDispatchError as exc:
            raise DuplicateIdempotentCallError(str(exc)) from exc
        except IntegrityError as exc:
            raise DuplicateIdempotentCallError(f"并发重复 idempotency_key={idempotency_key!r}") from exc

        t_start = time.monotonic()
        try:
            resp = self.provider.invoke(
                model_tier=model_tier,
                system_prompt=system_prompt,
                user_prompt=user_prompt,
                max_tokens=max_tokens,
            )
        except ProviderFailedBeforeDispatchError:
            with session_factory() as db2:
                AIBudgetService.release_reservation(db2, budget_cfg=self.budget_cfg, reservation_id=res_id)
            raise
        except Exception:
            # P3-R2: ProviderBillingUnknownError / TimeoutError / 任何未分类发送后异常均保守标记 BILLING_UNKNOWN
            with session_factory() as db2:
                AIBudgetService.mark_billing_unknown(db2, budget_cfg=self.budget_cfg, reservation_id=res_id)
            raise

        latency_ms = resp.latency_ms if resp.latency_ms >= 0 else int((time.monotonic() - t_start) * 1000)
        with session_factory() as db3:
            usage, st_after = AIBudgetService.settle_reservation(
                db3,
                budget_cfg=self.budget_cfg,
                reservation_id=res_id,
                actual_cost_usd=resp.actual_cost_usd,
                input_tokens=resp.input_tokens,
                output_tokens=resp.output_tokens,
                latency_ms=latency_ms,
                outcome="SUCCESS",
            )
            usage_id = usage.usage_id
            cost_usd = usage.cost_usd
            final_state = st_after.state

        digest = hashlib.sha256(resp.content.encode("utf-8")).hexdigest()
        return GatewayCallResult(
            trace_id=trace_id,
            task_type=task_type,
            model_tier=model_tier,
            provider_name=resp.provider_name,
            reservation_id=res_id,
            usage_id=usage_id,
            content=resp.content,
            content_sha256=digest,
            input_tokens=resp.input_tokens,
            output_tokens=resp.output_tokens,
            cost_usd=cost_usd,
            latency_ms=latency_ms,
            budget_state=final_state,
            budget_warning=(final_state in {"WARNING", "HARD_STOP"} or warn_on_res),
            outcome="SUCCESS",
        )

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
        idempotency_key: str | None = None,
        logical_task_id: str | None = None,
    ) -> GatewayCallResult:
        eff_task_id = logical_task_id or trace_id
        self._consume_task_quota(eff_task_id)
        model_tier = self.resolve_model_tier(task_type)
        req_digest = compute_request_digest(
            task_type=task_type,
            logical_task_id=eff_task_id,
            model_tier=model_tier,
            max_tokens=max_tokens,
            system_prompt=system_prompt,
            user_prompt=user_prompt,
        )
        try:
            res, st_after_res = AIBudgetService.reserve_budget(
                db,
                budget_cfg=self.budget_cfg,
                task_type=task_type,
                model_tier=model_tier,
                estimated_cost_usd=estimated_cost_usd,
                trace_id=trace_id,
                billing_month=billing_month,
                idempotency_key=idempotency_key,
                request_digest=req_digest,
            )
        except AIBudgetDuplicateDispatchError as exc:
            raise DuplicateIdempotentCallError(str(exc)) from exc
        except IntegrityError as exc:
            raise DuplicateIdempotentCallError(f"并发重复 idempotency_key={idempotency_key!r}") from exc
        t_start = time.monotonic()
        try:
            resp = self.provider.invoke(
                model_tier=model_tier,
                system_prompt=system_prompt,
                user_prompt=user_prompt,
                max_tokens=max_tokens,
            )
        except ProviderFailedBeforeDispatchError:
            AIBudgetService.release_reservation(db, budget_cfg=self.budget_cfg, reservation_id=res.reservation_id)
            raise
        except Exception:
            AIBudgetService.mark_billing_unknown(db, budget_cfg=self.budget_cfg, reservation_id=res.reservation_id)
            raise

        latency_ms = resp.latency_ms if resp.latency_ms >= 0 else int((time.monotonic() - t_start) * 1000)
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
