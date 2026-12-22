"""P0-04 PostgreSQL 16 真实环境集成测试（严禁自动回退 SQLite）。"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import text

from core.bootstrap import bootstrap_system
from core.config_service import ConfigService
from core.database import DatabaseManager
from core.logging_audit import AuditService
from core.models import PaperAccount
from core.readiness import OperationalReadinessService
from core.security import ActorRole
from core.settings import AppSettings
from core.types import TraceContext
from data.storage.duckdb_store import DuckDBParquetStore
from portfolio.accounts import AccountService
from risk.kill_switch.service import KillSwitchService

PG_URL = os.environ.get("PG_TEST_DATABASE_URL", "").strip()

pytestmark = pytest.mark.skipif(
    not PG_URL or not PG_URL.startswith("postgresql"),
    reason="NOT RUN: 未提供 PG_TEST_DATABASE_URL，PostgreSQL 16 集成测试不得回退 SQLite",
)


def _reset_pg_schema(db_url: str) -> None:
    mgr = DatabaseManager(db_url)
    with mgr.engine.begin() as conn:
        conn.execute(text("DROP SCHEMA IF EXISTS public CASCADE"))
        conn.execute(text("CREATE SCHEMA public"))
    mgr.engine.dispose()


def test_pg_full_lifecycle_migrations_recovery_and_isolation(tmp_path: Path):
    _reset_pg_schema(PG_URL)

    # 1. 空库迁移 -> 降级 -> 升级
    alembic_cfg = Config("alembic.ini")
    alembic_cfg.set_main_option("sqlalchemy.url", PG_URL)
    command.upgrade(alembic_cfg, "head")
    command.downgrade(alembic_cfg, "base")
    command.upgrade(alembic_cfg, "head")

    settings = AppSettings(
        app_env="production",
        trading_mode="paper",
        database_url=PG_URL,
        duckdb_path=tmp_path / "pg_test.duckdb",
        parquet_root=tmp_path / "parquet",
        log_dir=tmp_path / "logs",
        config_dir=Path("./config"),
        admin_api_token="pg_integration_strong_token_2026",
    )

    # 2. 初始化与账户隔离
    res1, db_mgr1, duck1 = bootstrap_system(settings)
    assert res1.status == "READY"
    assert res1.accounts_count == 3

    # 3. Decimal 与 UTC 带时区写入读取 + 第五节恢复场景
    with db_mgr1.session() as db:
        a = db.get(PaperAccount, "A_SPOT")
        b = db.get(PaperAccount, "B_PERP")
        assert a and b
        assert a.created_at.tzinfo is not None
        a.current_equity = Decimal("9875.25000000")
        a.peak_equity = Decimal("10320.50000000")
        b.current_equity = Decimal("10125.75000000")
        b.peak_equity = Decimal("10250.00000000")
        KillSwitchService.trigger(
            db,
            scope="A_SPOT",
            trigger_level="DAILY_BREAKER_2PCT",
            reason="PG 集成测试熔断",
            actor_id="risk_engine",
            trace=TraceContext(account_id="A_SPOT"),
        )

    # 4. 配置审批与历史保留
    with db_mgr1.session() as db:
        assert res1.active_config is not None
        bundle2 = res1.active_config.model_copy(deep=True)
        bundle2.risk.risk_limits.default_risk_per_trade_ratio = Decimal("0.003000")
        snap2 = ConfigService.apply_approved_bundle(
            db,
            bundle=bundle2,
            actor_role=ActorRole.HUMAN_ADMIN,
            actor_id="pg_admin",
            is_human_approved=True,
            change_reason="PG 审批测试",
            trace=TraceContext(),
        )
        assert snap2.version_num == 2

    # 5. 事务回滚保护
    with pytest.raises(RuntimeError, match="pg_rollback"):
        with db_mgr1.session() as db:
            AuditService.append(
                db,
                event_type="PG_ROLLBACK",
                actor_role=ActorRole.SYSTEM_CORE.value,
                actor_id="test",
                action="ACT",
                resource_type="t",
                resource_id="1",
                trace=TraceContext(),
            )
            raise RuntimeError("pg_rollback")

    # 6. 模拟应用重启：释放连接池并重建连接读取恢复状态
    db_mgr1.engine.dispose()
    res2, db_mgr2, duck2 = bootstrap_system(settings)
    assert res2.config_version_num == 2

    with db_mgr2.session() as db:
        accs = {x.account_id: x for x in AccountService.list_accounts(db)}
        assert len(accs) == 3
        assert accs["A_SPOT"].current_equity == Decimal("9875.25000000")
        assert accs["A_SPOT"].peak_equity == Decimal("10320.50000000")
        assert accs["B_PERP"].current_equity == Decimal("10125.75000000")
        assert KillSwitchService.is_blocked(db, "A_SPOT") is True
        assert KillSwitchService.is_blocked(db, "B_PERP") is False
        ok, bad = AuditService.verify_chain(db)
        assert ok is True and bad is None

    # 7. 数据库不可用降级
    bad_mgr = DatabaseManager("postgresql+psycopg://bad:bad@127.0.0.1:59999/none?connect_timeout=1")
    report_down = OperationalReadinessService.evaluate(
        settings=settings, db_mgr=bad_mgr, duck_store=duck2
    )
    assert report_down.infrastructure_ready is False
    assert report_down.allow_new_risk is False
    assert "database_unavailable" in report_down.degraded_reasons
