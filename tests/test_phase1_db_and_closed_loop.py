"""PHASE 1 数据库迁移、隔离账户、重启恢复、Kill Switch、审计、预算与闭环测试。"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from fastapi.testclient import TestClient

from agents.budget import AIBudgetExhaustedError, AIBudgetService
from api.app import create_app
from core.bootstrap import bootstrap_system
from core.config_service import ConfigService
from core.database import DatabaseManager
from core.logging_audit import AuditService
from core.models import AuditLog, PaperAccount
from core.security import ActorRole
from core.settings import AppSettings
from core.types import TraceContext
from portfolio.accounts import AccountService
from risk.kill_switch.service import KillSwitchService


def _run_alembic_upgrade(db_url: str) -> Config:
    alembic_cfg = Config("alembic.ini")
    alembic_cfg.set_main_option("sqlalchemy.url", db_url)
    command.upgrade(alembic_cfg, "head")
    return alembic_cfg


def _make_settings(tmp_path: Path, db_url: str) -> AppSettings:
    return AppSettings(
        trading_mode="paper",
        database_url=db_url,
        duckdb_path=tmp_path / "test.duckdb",
        parquet_root=tmp_path / "parquet",
        log_dir=tmp_path / "logs",
        config_dir=Path("./config"),
        admin_api_token="test_secret_token",
    )


def test_01_and_02_clean_start_and_alembic_migration(tmp_path: Path):
    db_file = tmp_path / "clean.db"
    db_url = f"sqlite+pysqlite:///{db_file}"
    alembic_cfg = _run_alembic_upgrade(db_url)
    command.downgrade(alembic_cfg, "base")
    command.upgrade(alembic_cfg, "head")

    settings = _make_settings(tmp_path, db_url)
    res, _, _ = bootstrap_system(settings)
    assert res.status == "READY"
    assert res.db_healthy is True
    assert res.accounts_count == 3
    assert res.config_version_num == 1


def test_07_08_09_abc_isolation_idempotency_and_restart_recovery(tmp_path: Path):
    db_url = f"sqlite+pysqlite:///{tmp_path / 'iso.db'}"
    _run_alembic_upgrade(db_url)
    settings = _make_settings(tmp_path, db_url)

    # 第一次启动
    res1, db_mgr1, _ = bootstrap_system(settings)
    assert res1.accounts_count == 3

    # 修改 A 账户权益，验证 B/C 不受影响，且重启后保留
    with db_mgr1.session() as db:
        acc_a = db.get(PaperAccount, "A_SPOT")
        assert acc_a is not None
        acc_a.current_equity = Decimal("10250.00000000")
        acc_a.peak_equity = Decimal("10250.00000000")

    # 模拟停止并第二次重启（重复初始化）
    res2, db_mgr2, _ = bootstrap_system(settings)
    assert res2.config_version_id == res1.config_version_id
    with db_mgr2.session() as db:
        accounts = AccountService.list_accounts(db)
        assert len(accounts) == 3  # 无重复账户
        by_id = {a.account_id: a for a in accounts}
        assert by_id["A_SPOT"].current_equity == Decimal("10250.00000000")
        assert by_id["B_PERP"].current_equity == Decimal("10000.00000000")
        assert by_id["C_PORTFOLIO"].current_equity == Decimal("10000.00000000")


def test_12_config_history_and_rollback(tmp_path: Path):
    db_url = f"sqlite+pysqlite:///{tmp_path / 'cfg_hist.db'}"
    _run_alembic_upgrade(db_url)
    settings = _make_settings(tmp_path, db_url)
    res, db_mgr, _ = bootstrap_system(settings)
    assert res.active_config is not None

    with db_mgr.session() as db:
        bundle2 = res.active_config.model_copy(deep=True)
        bundle2.risk.risk_limits.default_risk_per_trade_ratio = Decimal("0.003000")
        snap2 = ConfigService.apply_approved_bundle(
            db,
            bundle=bundle2,
            actor_role=ActorRole.HUMAN_ADMIN,
            actor_id="admin_1",
            is_human_approved=True,
            change_reason="测试调高默认风险至 0.30%",
            trace=TraceContext(),
        )
        assert snap2.version_num == 2

        snap3 = ConfigService.rollback_to_version(
            db,
            target_version_num=1,
            actor_role=ActorRole.HUMAN_ADMIN,
            actor_id="admin_1",
            is_human_approved=True,
            reason="回滚到基线配置",
            trace=TraceContext(),
        )
        assert snap3.version_num == 3
        history = ConfigService.list_history(db)
        assert len(history) == 3
        assert history[0].status == "ACTIVE"
        assert history[1].status == "SUPERSEDED"


def test_13_kill_switch_persistence_and_human_reset(tmp_path: Path):
    db_url = f"sqlite+pysqlite:///{tmp_path / 'ks.db'}"
    _run_alembic_upgrade(db_url)
    settings = _make_settings(tmp_path, db_url)
    _, db_mgr, _ = bootstrap_system(settings)

    with db_mgr.session() as db:
        KillSwitchService.trigger(
            db,
            scope="A_SPOT",
            trigger_level="DAILY_BREAKER_2PCT",
            reason="触发单日 2% 熔断测试",
            actor_id="risk_engine",
            trace=TraceContext(account_id="A_SPOT"),
        )
        assert KillSwitchService.is_blocked(db, "A_SPOT") is True
        assert KillSwitchService.is_blocked(db, "B_PERP") is False

    # 模拟重启后状态依然持久化阻断
    _, db_mgr2, _ = bootstrap_system(settings)
    with db_mgr2.session() as db:
        assert KillSwitchService.is_blocked(db, "A_SPOT") is True
        KillSwitchService.reset(
            db,
            scope="A_SPOT",
            actor_role=ActorRole.HUMAN_ADMIN,
            actor_id="admin_1",
            is_human_approved=True,
            reason="人工确认恢复",
            trace=TraceContext(account_id="A_SPOT"),
        )
        assert KillSwitchService.is_blocked(db, "A_SPOT") is False


def test_14_ai_budget_80_and_100_boundaries(tmp_path: Path):
    db_url = f"sqlite+pysqlite:///{tmp_path / 'budget.db'}"
    _run_alembic_upgrade(db_url)
    settings = _make_settings(tmp_path, db_url)
    res, db_mgr, _ = bootstrap_system(settings)
    assert res.active_config is not None
    budget_cfg = res.active_config.research.ai_budget

    with db_mgr.session() as db:
        # 消费 40 USD -> 80% WARNING
        _, st1 = AIBudgetService.record_usage(
            db,
            budget_cfg=budget_cfg,
            task_type="hunter_scan",
            model_tier="low_cost_fast",
            input_tokens=1000,
            output_tokens=500,
            cost_usd=Decimal("40.00"),
            latency_ms=800,
            outcome="success",
            trace_id="trc_1",
        )
        assert st1.state == "WARNING"

        # 再消费 10 USD -> 100% HARD_STOP
        _, st2 = AIBudgetService.record_usage(
            db,
            budget_cfg=budget_cfg,
            task_type="strategist_gen",
            model_tier="high_reasoning",
            input_tokens=2000,
            output_tokens=1000,
            cost_usd=Decimal("10.00"),
            latency_ms=1500,
            outcome="success",
            trace_id="trc_2",
        )
        assert st2.state == "HARD_STOP"

        # 超过 100% 后再次调用应被阻断
        with pytest.raises(AIBudgetExhaustedError):
            AIBudgetService.record_usage(
                db,
                budget_cfg=budget_cfg,
                task_type="hunter_scan",
                model_tier="low_cost_fast",
                input_tokens=100,
                output_tokens=50,
                cost_usd=Decimal("0.01"),
                latency_ms=200,
                outcome="blocked",
                trace_id="trc_3",
            )


def test_16_audit_log_chain_integrity_and_tamper_detection(tmp_path: Path):
    db_url = f"sqlite+pysqlite:///{tmp_path / 'audit.db'}"
    _run_alembic_upgrade(db_url)
    settings = _make_settings(tmp_path, db_url)
    _, db_mgr, _ = bootstrap_system(settings)

    with db_mgr.session() as db:
        ok, bad_seq = AuditService.verify_chain(db)
        assert ok is True and bad_seq is None

        # 模拟篡改第 1 条审计记录
        first = db.query(AuditLog).filter(AuditLog.seq_no == 1).one()
        first.action = "TAMPERED_ACTION"
        db.flush()

        ok2, bad_seq2 = AuditService.verify_chain(db)
        assert ok2 is False and bad_seq2 == 1


def test_17_database_unavailable_safe_degradation(tmp_path: Path):
    # 指向不存在的 PostgreSQL 端口模拟数据库不可用
    bad_settings = _make_settings(
        tmp_path,
        "postgresql+psycopg://bad:bad@127.0.0.1:59999/nonexistent?connect_timeout=1",
    )
    res, _, _ = bootstrap_system(bad_settings)
    assert res.status == "DEGRADED"
    assert res.db_healthy is False
    assert res.degraded_reason is not None


def test_18_minimal_closed_loop_api_and_auth(tmp_path: Path):
    db_url = f"sqlite+pysqlite:///{tmp_path / 'api.db'}"
    _run_alembic_upgrade(db_url)
    settings = _make_settings(tmp_path, db_url)
    bootstrap_system(settings)
    app = create_app(settings, run_bootstrap=False)
    client = TestClient(app)

    # 未鉴权访问受保护接口（含 /ui）均被拒绝
    assert client.get("/status").status_code == 401
    assert client.get("/accounts").status_code == 401
    assert client.get("/ui").status_code == 401

    headers = {"X-Admin-Token": "test_secret_token"}
    health = client.get("/health").json()
    assert health["status"] == "ALIVE"
    assert health["trading_mode"] == "paper"

    st = client.get("/status", headers=headers).json()
    assert st["status"] == "READY"
    assert st["allow_new_risk"] is False
    assert st["audit_tail_valid"] is True
    assert st["audit_full_last_status"] == "NOT_CHECKED"

    accs = client.get("/accounts", headers=headers).json()
    assert len(accs) == 3

    ui = client.get("/ui", headers=headers)
    assert ui.status_code == 200
    assert "A_SPOT" in ui.text
