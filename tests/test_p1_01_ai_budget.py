"""P1-01 AI 预算预占、实际结算、释放、防重复结算与跨月回归测试。"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config

from agents.budget import AIBudgetExhaustedError, AIBudgetService, AIBudgetStateError
from core.bootstrap import bootstrap_system
from core.settings import AppSettings
from core.types import PrecisionError


def _init_budget(tmp_path: Path):
    db_url = f"sqlite+pysqlite:///{tmp_path / 'p1_01.db'}"
    cfg = Config("alembic.ini")
    cfg.set_main_option("sqlalchemy.url", db_url)
    command.upgrade(cfg, "head")
    settings = AppSettings(
        trading_mode="paper",
        database_url=db_url,
        duckdb_path=tmp_path / "t.duckdb",
        parquet_root=tmp_path / "parquet",
        log_dir=tmp_path / "logs",
        config_dir=Path("./config"),
        admin_api_token="test_token",
    )
    res, db_mgr, _ = bootstrap_system(settings)
    assert res.active_config is not None
    return res.active_config.research.ai_budget, db_mgr


def test_p1_01_reserve_settle_release_and_cross_month(tmp_path: Path):
    budget_cfg, db_mgr = _init_budget(tmp_path)

    with db_mgr.session() as db:
        # 1. 预占 30 USD -> 剩余 20 USD
        r1, st1 = AIBudgetService.reserve_budget(
            db,
            budget_cfg=budget_cfg,
            task_type="hunter_scan",
            model_tier="high_reasoning",
            estimated_cost_usd=Decimal("30.00"),
            trace_id="trc_1",
            billing_month="2026-12",
        )
        assert st1.reserved_usd == Decimal("30.00000000")
        assert st1.remaining_usd == Decimal("20.00000000")

        # 2. 再预占 25 USD 应超限被拒
        with pytest.raises(AIBudgetExhaustedError):
            AIBudgetService.reserve_budget(
                db,
                budget_cfg=budget_cfg,
                task_type="hunter_scan",
                model_tier="high_reasoning",
                estimated_cost_usd=Decimal("25.00"),
                trace_id="trc_2",
                billing_month="2026-12",
            )

        # 3. 真实结算 r1（实付 12.50 USD，释放剩余 17.50 占用）
        usage, st2 = AIBudgetService.settle_reservation(
            db,
            budget_cfg=budget_cfg,
            reservation_id=r1.reservation_id,
            actual_cost_usd=Decimal("12.50"),
            input_tokens=5000,
            output_tokens=1200,
            latency_ms=900,
            outcome="success",
        )
        assert usage.cost_usd == Decimal("12.50000000")
        assert st2.spent_usd == Decimal("12.50000000")
        assert st2.reserved_usd == Decimal("0.00000000")
        assert st2.remaining_usd == Decimal("37.50000000")

        # 4. 重复结算保护
        with pytest.raises(AIBudgetStateError, match="禁止重复结算"):
            AIBudgetService.settle_reservation(
                db,
                budget_cfg=budget_cfg,
                reservation_id=r1.reservation_id,
                actual_cost_usd=Decimal("1.00"),
                input_tokens=100,
                output_tokens=50,
                latency_ms=100,
                outcome="dup",
            )

        # 5. 预占并释放
        r2, st3 = AIBudgetService.reserve_budget(
            db,
            budget_cfg=budget_cfg,
            task_type="strategist",
            model_tier="low_cost_fast",
            estimated_cost_usd=Decimal("10.00"),
            trace_id="trc_3",
            billing_month="2026-12",
        )
        assert st3.reserved_usd == Decimal("10.00000000")
        st4 = AIBudgetService.release_reservation(
            db, budget_cfg=budget_cfg, reservation_id=r2.reservation_id
        )
        assert st4.reserved_usd == Decimal("0.00000000")
        assert st4.remaining_usd == Decimal("37.50000000")

        # 6. 跨月独立额度：2027-01 拥有完整 50 USD 额度
        st_next = AIBudgetService.get_status(db, budget_cfg, billing_month="2027-01")
        assert st_next.remaining_usd == Decimal("50.00000000")


def test_p1_01_invalid_and_negative_amounts_rejected(tmp_path: Path):
    budget_cfg, db_mgr = _init_budget(tmp_path)
    with db_mgr.session() as db:
        with pytest.raises(AIBudgetStateError):
            AIBudgetService.reserve_budget(
                db,
                budget_cfg=budget_cfg,
                task_type="x",
                model_tier="low_cost_fast",
                estimated_cost_usd=Decimal("-1.00"),
                trace_id="t",
            )
        with pytest.raises(PrecisionError):
            AIBudgetService.reserve_budget(
                db,
                budget_cfg=budget_cfg,
                task_type="x",
                model_tier="low_cost_fast",
                estimated_cost_usd=1.5,  # type: ignore[arg-type]
                trace_id="t",
            )
