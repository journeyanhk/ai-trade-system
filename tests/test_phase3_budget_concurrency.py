"""PHASE 3 TD-02: AI 预算空月份单行锁与并发预占保护单元测试。"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest

from agents.budget import AIBudgetExhaustedError, AIBudgetService
from core.config_schema import AIBudgetConfig
from core.database import DatabaseManager
from core.models import AIBudgetMonthLock, Base


def _cfg() -> AIBudgetConfig:
    return AIBudgetConfig(
        monthly_budget_usd=Decimal("50.00"),
        warning_threshold_ratio=Decimal("0.80"),
        hard_stop_threshold_ratio=Decimal("1.00"),
        max_calls_per_task=20,
        allow_ai_budget_auto_increase=False,
        model_routing={
            "simple_task": "low_cost_fast",
            "complex_research": "high_reasoning",
            "independent_verification": "strict_reasoning",
        },
    )


def test_td_02_empty_month_creates_lock_row_and_blocks_over_budget(tmp_path: Path) -> None:
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'bud.sqlite'}")
    Base.metadata.create_all(mgr.engine)
    cfg = _cfg()
    month = "2099-02"

    with mgr.session() as db:
        res1, st1 = AIBudgetService.reserve_budget(
            db,
            budget_cfg=cfg,
            task_type="market_hunter",
            model_tier="low_cost_fast",
            estimated_cost_usd=Decimal("30.00"),
            trace_id="tr_1",
            billing_month=month,
        )
        assert st1.reserved_usd == Decimal("30.00000000")
        assert st1.remaining_usd == Decimal("20.00000000")
        assert db.get(AIBudgetMonthLock, month) is not None

        with pytest.raises(AIBudgetExhaustedError):
            AIBudgetService.reserve_budget(
                db,
                budget_cfg=cfg,
                task_type="market_hunter",
                model_tier="low_cost_fast",
                estimated_cost_usd=Decimal("30.00"),
                trace_id="tr_2",
                billing_month=month,
            )

        st_rel = AIBudgetService.release_reservation(db, budget_cfg=cfg, reservation_id=res1.reservation_id)
        assert st_rel.reserved_usd == Decimal("0.00000000")
        assert st_rel.remaining_usd == Decimal("50.00000000")

        # 释放后可再次预占 40.00 -> 触发 WARNING (>=80%)
        _, st_warn = AIBudgetService.reserve_budget(
            db,
            budget_cfg=cfg,
            task_type="market_hunter",
            model_tier="low_cost_fast",
            estimated_cost_usd=Decimal("40.00"),
            trace_id="tr_3",
            billing_month=month,
        )
        assert st_warn.state == "WARNING"
    mgr.engine.dispose()
