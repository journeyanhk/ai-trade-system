"""PHASE 3 统一 AI 网关测试：路由、80%告警/100%硬停、失败释放与 max_calls_per_task 防死循环。"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest

from agents.budget import AIBudgetExhaustedError, AIBudgetService
from agents.gateway import (
    AIGateway,
    AILoopLimitExceededError,
    OfflineMockProvider,
    ProviderFailedBeforeDispatchError,
    ProviderResponse,
)
from core.config_schema import AIBudgetConfig
from core.database import DatabaseManager
from core.models import Base


def _cfg(*, monthly: str = "50.00", max_calls: int = 3) -> AIBudgetConfig:
    return AIBudgetConfig(
        monthly_budget_usd=Decimal(monthly),
        warning_threshold_ratio=Decimal("0.80"),
        hard_stop_threshold_ratio=Decimal("1.00"),
        max_calls_per_task=max_calls,
        allow_ai_budget_auto_increase=False,
        model_routing={
            "simple_task": "low_cost_fast",
            "complex_research": "high_reasoning",
            "independent_verification": "strict_reasoning",
        },
    )


def test_gateway_routing_budget_settle_warning_and_hard_stop(tmp_path: Path) -> None:
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'gw.sqlite'}")
    Base.metadata.create_all(mgr.engine)
    provider = OfflineMockProvider(default_cost_usd=Decimal("20.00"))
    gw = AIGateway(provider=provider, budget_cfg=_cfg(monthly="50.00", max_calls=10))
    month = "2099-03"

    with mgr.session() as db:
        r1 = gw.call(
            db, task_type="simple_task", trace_id="t_gw_1",
            system_prompt="sys", user_prompt="hello", estimated_cost_usd=Decimal("20.00"),
            billing_month=month,
        )
        assert r1.model_tier == "low_cost_fast"
        assert r1.budget_state == "NORMAL"
        assert r1.budget_warning is False

        r2 = gw.call(
            db, task_type="complex_research", trace_id="t_gw_2",
            system_prompt="sys", user_prompt="deep", estimated_cost_usd=Decimal("20.00"),
            billing_month=month,
        )
        assert r2.model_tier == "high_reasoning"
        assert r2.budget_state == "WARNING"
        assert r2.budget_warning is True

        # 剩余 $10，申请 $15 必须直接拒绝且不调用 provider
        calls_before = len(provider.calls)
        with pytest.raises(AIBudgetExhaustedError):
            gw.call(
                db, task_type="independent_verification", trace_id="t_gw_3",
                system_prompt="sys", user_prompt="verify", estimated_cost_usd=Decimal("15.00"),
                billing_month=month,
            )
        assert len(provider.calls) == calls_before
    mgr.engine.dispose()


def test_gateway_releases_reservation_on_provider_error_and_enforces_loop_limit(tmp_path: Path) -> None:
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'gw2.sqlite'}")
    Base.metadata.create_all(mgr.engine)

    def _boom(*args):
        raise ProviderFailedBeforeDispatchError("transient_pre_dispatch_error")

    gw_err = AIGateway(provider=OfflineMockProvider(handler=_boom), budget_cfg=_cfg(monthly="50.00", max_calls=2))
    month = "2099-04"
    with mgr.session() as db:
        with pytest.raises(ProviderFailedBeforeDispatchError, match="transient_pre_dispatch_error"):
            gw_err.call(
                db, task_type="simple_task", trace_id="t_loop",
                system_prompt="s", user_prompt="u", estimated_cost_usd=Decimal("10.00"),
                billing_month=month,
            )
        # 失败预占已释放，剩余预算仍为 $50
        st = AIBudgetService.get_status(db, gw_err.budget_cfg, month)
        assert st.reserved_usd == Decimal("0.00000000")
        assert st.remaining_usd == Decimal("50.00000000")

    gw_ok = AIGateway(
        provider=OfflineMockProvider(
            handler=lambda m, s, u, mt: ProviderResponse("ok", 10, 5, Decimal("0.01"), 3)
        ),
        budget_cfg=_cfg(monthly="50.00", max_calls=2),
    )
    with mgr.session() as db:
        gw_ok.call(db, task_type="simple_task", trace_id="t_same", system_prompt="s", user_prompt="1", estimated_cost_usd=Decimal("1.00"), billing_month=month)
        gw_ok.call(db, task_type="simple_task", trace_id="t_same", system_prompt="s", user_prompt="2", estimated_cost_usd=Decimal("1.00"), billing_month=month)
        with pytest.raises(AILoopLimitExceededError):
            gw_ok.call(db, task_type="simple_task", trace_id="t_same", system_prompt="s", user_prompt="3", estimated_cost_usd=Decimal("1.00"), billing_month=month)
    mgr.engine.dispose()
