"""第五节：A/B/C 账户状态、历史高点、Kill Switch、配置与审计重启恢复专项验证。"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

from alembic import command
from alembic.config import Config
from fastapi.testclient import TestClient

from api.app import create_app
from core.bootstrap import bootstrap_system
from core.config_service import ConfigService
from core.logging_audit import AuditService
from core.models import PaperAccount
from core.readiness import OperationalReadinessService
from core.settings import AppSettings
from core.types import TraceContext
from portfolio.accounts import AccountService
from risk.kill_switch.service import KillSwitchService


def test_state_recovery_and_isolation_exact_scenario(tmp_path: Path):
    db_url = f"sqlite+pysqlite:///{tmp_path / 'recovery.db'}"
    cfg = Config("alembic.ini")
    cfg.set_main_option("sqlalchemy.url", db_url)
    command.upgrade(cfg, "head")

    settings = AppSettings(
        trading_mode="paper",
        database_url=db_url,
        duckdb_path=tmp_path / "rec.duckdb",
        parquet_root=tmp_path / "parquet",
        log_dir=tmp_path / "logs",
        config_dir=Path("./config"),
        admin_api_token="recovery_test_token_12345",
    )

    res1, db_mgr1, _ = bootstrap_system(settings)
    assert res1.config_version_num == 1

    # 写入指定测试账户状态
    with db_mgr1.session() as db:
        a = db.get(PaperAccount, "A_SPOT")
        b = db.get(PaperAccount, "B_PERP")
        c = db.get(PaperAccount, "C_PORTFOLIO")
        assert a and b and c

        a.current_equity = Decimal("9875.25000000")
        a.peak_equity = Decimal("10320.50000000")
        b.current_equity = Decimal("10125.75000000")
        b.peak_equity = Decimal("10250.00000000")
        c.current_equity = Decimal("10000.00000000")
        c.peak_equity = Decimal("10000.00000000")

        KillSwitchService.trigger(
            db,
            scope="A_SPOT",
            trigger_level="DAILY_BREAKER_2PCT",
            reason="A_SPOT 测试熔断",
            actor_id="risk_engine",
            trace=TraceContext(account_id="A_SPOT"),
        )

    # 1. 重复 bootstrap
    res2, db_mgr2, duck2 = bootstrap_system(settings)
    assert res2.config_version_id == res1.config_version_id
    assert res2.config_version_num == 1

    # 2. 模拟重启应用进程（全新 create_app 只读加载）
    db_mgr1.engine.dispose()
    db_mgr2.engine.dispose()
    app = create_app(settings, run_bootstrap=False)
    client = TestClient(app)
    headers = {"X-Admin-Token": "recovery_test_token_12345"}

    # 3. 核对全部 8 项不变量
    accs = client.get("/accounts", headers=headers).json()
    assert len(accs) == 3  # 账户数量不增加
    by_id = {x["account_id"]: x for x in accs}
    assert set(by_id.keys()) == {"A_SPOT", "B_PERP", "C_PORTFOLIO"}
    assert Decimal(by_id["A_SPOT"]["current_equity"]) == Decimal("9875.25000000")
    assert Decimal(by_id["A_SPOT"]["peak_equity"]) == Decimal("10320.50000000")
    assert Decimal(by_id["B_PERP"]["current_equity"]) == Decimal("10125.75000000")
    assert Decimal(by_id["B_PERP"]["peak_equity"]) == Decimal("10250.00000000")
    assert Decimal(by_id["C_PORTFOLIO"]["current_equity"]) == Decimal("10000.00000000")
    assert Decimal(by_id["C_PORTFOLIO"]["peak_equity"]) == Decimal("10000.00000000")

    ks_rows = client.get("/risk/kill-switch", headers=headers).json()
    ks_map = {x["scope"]: x for x in ks_rows}
    assert ks_map["A_SPOT"]["is_active"] is True
    assert ks_map["B_PERP"]["is_active"] is False
    assert ks_map["C_PORTFOLIO"]["is_active"] is False
    assert ks_map["GLOBAL"]["is_active"] is False

    st = client.get("/status", headers=headers).json()
    assert st["active_config"]["version_num"] == 1
    assert st["active_config"]["config_hash"] == res1.config_hash
    assert st["allow_new_risk"] is False
    assert "kill_switch_active:A_SPOT" in st["degraded_reasons"]

    with app.state.db_mgr.session() as db:
        chain_ok, bad_seq = AuditService.verify_chain(db)
        assert chain_ok is True and bad_seq is None
        assert KillSwitchService.is_blocked(db, "A_SPOT") is True
        assert KillSwitchService.is_blocked(db, "B_PERP") is False
        assert KillSwitchService.is_blocked(db, "C_PORTFOLIO") is False
