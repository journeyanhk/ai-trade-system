"""P0-01 统一运行就绪度、风险许可与 Kill Switch 缺失保护状态组合测试。"""

from __future__ import annotations

from pathlib import Path

from alembic import command
from alembic.config import Config

from core.bootstrap import bootstrap_system
from core.database import DatabaseManager
from core.models import AuditLog, ConfigSnapshot, KillSwitchState
from core.readiness import OperationalReadinessService
from core.settings import AppSettings
from core.types import TraceContext
from data.storage.duckdb_store import DuckDBParquetStore
from risk.kill_switch.service import KillSwitchService


def _init_env(tmp_path: Path):
    db_url = f"sqlite+pysqlite:///{tmp_path / 'p0_01.db'}"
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
    _, db_mgr, duck_store = bootstrap_system(settings)
    return settings, db_mgr, duck_store


def test_p0_01_default_phase1_execution_and_new_risk_disabled(tmp_path: Path):
    settings, db_mgr, duck_store = _init_env(tmp_path)
    report = OperationalReadinessService.evaluate(
        settings=settings, db_mgr=db_mgr, duck_store=duck_store
    )
    assert report.service_alive is True
    assert report.infrastructure_ready is True
    assert report.execution_enabled is False
    assert report.allow_new_risk is False
    assert report.risk_reduction_permitted is True
    assert report.risk_reduction_available is False
    assert "execution_engine_not_implemented_phase1" in report.degraded_reasons


def test_p0_01_missing_kill_switch_treated_as_blocked_and_not_ready(tmp_path: Path):
    settings, db_mgr, duck_store = _init_env(tmp_path)
    with db_mgr.session() as db:
        row = db.query(KillSwitchState).filter(KillSwitchState.scope == "GLOBAL").one()
        db.delete(row)
        db.flush()
        # 缺失 GLOBAL 时，is_blocked 必须返回 True（不得默认未触发）
        assert KillSwitchService.is_blocked(db, "A_SPOT") is True

    report = OperationalReadinessService.evaluate(
        settings=settings,
        db_mgr=db_mgr,
        duck_store=duck_store,
        execution_subsystem_enabled=True,
    )
    assert report.infrastructure_ready is False
    assert report.execution_enabled is False
    assert report.allow_new_risk is False
    assert "missing_kill_switch_state:GLOBAL" in report.degraded_reasons


def test_p0_01_active_kill_switch_blocks_execution_but_allows_risk_reduction(tmp_path: Path):
    settings, db_mgr, duck_store = _init_env(tmp_path)
    with db_mgr.session() as db:
        KillSwitchService.trigger(
            db,
            scope="GLOBAL",
            trigger_level="GLOBAL_DRAWDOWN_10PCT",
            reason="测试全局熔断",
            actor_id="risk_engine",
            trace=TraceContext(),
        )

    report = OperationalReadinessService.evaluate(
        settings=settings,
        db_mgr=db_mgr,
        duck_store=duck_store,
        execution_subsystem_enabled=True,
    )
    assert report.infrastructure_ready is True
    assert report.execution_enabled is False
    assert report.allow_new_risk is False
    assert report.risk_reduction_permitted is True
    assert report.risk_reduction_available is True
    assert "kill_switch_active:GLOBAL" in report.degraded_reasons


def test_p0_01_audit_corruption_and_missing_config_and_db_down(tmp_path: Path):
    settings, db_mgr, duck_store = _init_env(tmp_path)

    # 1. 篡改审计链尾 + 移除 ACTIVE 配置
    with db_mgr.session() as db:
        last_audit = db.query(AuditLog).order_by(AuditLog.seq_no.desc()).first()
        assert last_audit is not None
        last_audit.action = "TAMPERED"
        snap = db.query(ConfigSnapshot).filter(ConfigSnapshot.status == "ACTIVE").one()
        snap.status = "SUPERSEDED"

    report = OperationalReadinessService.evaluate(
        settings=settings,
        db_mgr=db_mgr,
        duck_store=duck_store,
        execution_subsystem_enabled=True,
    )
    assert report.infrastructure_ready is False
    assert report.execution_enabled is False
    assert report.allow_new_risk is False
    assert "missing_active_config" in report.degraded_reasons
    assert "audit_tail_corrupted" in report.degraded_reasons

    # 2. 数据库不可用时进入完全安全降级
    bad_db = DatabaseManager("postgresql+psycopg://bad:bad@127.0.0.1:59999/none?connect_timeout=1")
    report_down = OperationalReadinessService.evaluate(
        settings=settings,
        db_mgr=bad_db,
        duck_store=DuckDBParquetStore(tmp_path / "t2.duckdb", tmp_path / "p2"),
        execution_subsystem_enabled=True,
    )
    assert report_down.service_alive is True
    assert report_down.infrastructure_ready is False
    assert report_down.allow_new_risk is False
    assert report_down.risk_reduction_available is False
    assert "database_unavailable" in report_down.degraded_reasons
