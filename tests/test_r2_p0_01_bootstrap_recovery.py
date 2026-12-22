"""R2-P0-01 关键状态缺失恢复、启动状态机分类与老库升级兼容测试（全部在隔离 Fixture 中完成）。"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

from alembic import command
from alembic.config import Config

from core.bootstrap import BootstrapPhase, bootstrap_system
from core.models import ConfigSnapshot, KillSwitchState, PaperAccount, SystemBootstrapState
from core.readiness import OperationalReadinessService
from core.settings import AppSettings
from core.types import TraceContext
from risk.kill_switch.service import KillSwitchService


def _prep(tmp_path: Path, name: str = "r2_p0_01.db", revision: str = "head"):
    db_url = f"sqlite+pysqlite:///{tmp_path / name}"
    cfg = Config("alembic.ini")
    cfg.set_main_option("sqlalchemy.url", db_url)
    command.upgrade(cfg, revision)
    settings = AppSettings(
        trading_mode="paper",
        database_url=db_url,
        duckdb_path=tmp_path / f"{name}.duckdb",
        parquet_root=tmp_path / f"parquet_{name}",
        log_dir=tmp_path / f"logs_{name}",
        config_dir=Path("./config"),
        admin_api_token="test_token_1234567890",
    )
    return settings, cfg


def test_r2_p0_01_first_init_and_normal_restart(tmp_path: Path):
    settings, _ = _prep(tmp_path, "first_and_normal.db")
    r1, _, _ = bootstrap_system(settings)
    assert r1.bootstrap_phase == BootstrapPhase.FIRST_INITIALIZATION
    assert r1.status == "READY"

    r2, _, _ = bootstrap_system(settings)
    assert r2.bootstrap_phase == BootstrapPhase.NORMAL_RESTART
    assert r2.status == "READY"


def test_r2_p0_01_triggered_kill_switch_preserved_on_restart(tmp_path: Path):
    settings, _ = _prep(tmp_path, "ks_restart.db")
    _, db_mgr, _ = bootstrap_system(settings)
    with db_mgr.session() as db:
        KillSwitchService.trigger(
            db,
            scope="A_SPOT",
            trigger_level="DAILY_BREAKER_2PCT",
            reason="触发熔断",
            actor_id="risk_engine",
            trace=TraceContext(account_id="A_SPOT"),
        )

    r2, db_mgr2, _ = bootstrap_system(settings)
    assert r2.bootstrap_phase == BootstrapPhase.NORMAL_RESTART
    with db_mgr2.session() as db:
        assert KillSwitchService.is_blocked(db, "A_SPOT") is True


def test_r2_p0_01_missing_kill_switch_blocks_auto_recreation(tmp_path: Path):
    settings, _ = _prep(tmp_path, "missing_ks.db")
    _, db_mgr, duck = bootstrap_system(settings)

    with db_mgr.session() as db:
        row = db.query(KillSwitchState).filter(KillSwitchState.scope == "A_SPOT").one()
        db.delete(row)

    # 再次启动禁止自动重建 NORMAL Kill Switch
    r2, db_mgr2, _ = bootstrap_system(settings)
    assert r2.status == "RECOVERY_REQUIRED"
    assert r2.bootstrap_phase == BootstrapPhase.RECOVERY_REQUIRED
    assert "kill_switch:A_SPOT" in r2.missing_states
    assert len(r2.recovery_instructions) >= 1

    with db_mgr2.session() as db:
        assert db.query(KillSwitchState).filter(KillSwitchState.scope == "A_SPOT").scalar() is None
        assert KillSwitchService.is_blocked(db, "A_SPOT") is True

    rep = OperationalReadinessService.evaluate(settings=settings, db_mgr=db_mgr2, duck_store=duck)
    assert rep.infrastructure_ready is False
    assert rep.allow_new_risk is False
    assert rep.risk_reduction_available is False
    assert rep.risk_reduction_permitted is True


def test_r2_p0_01_missing_account_blocks_auto_reset_equity(tmp_path: Path):
    settings, _ = _prep(tmp_path, "missing_acc.db")
    _, db_mgr, _ = bootstrap_system(settings)

    with db_mgr.session() as db:
        # 先删除外键关联的 RiskBudgetSnapshot 再删 PaperAccount 模拟部分记录丢失
        from core.models import RiskBudgetSnapshot

        db.query(RiskBudgetSnapshot).filter(RiskBudgetSnapshot.account_id == "B_PERP").delete()
        db.query(PaperAccount).filter(PaperAccount.account_id == "B_PERP").delete()

    r2, db_mgr2, _ = bootstrap_system(settings)
    assert r2.status == "RECOVERY_REQUIRED"
    assert "paper_account:B_PERP" in r2.missing_states
    with db_mgr2.session() as db:
        assert db.get(PaperAccount, "B_PERP") is None  # 绝不自动重建


def test_r2_p0_01_missing_active_config_blocks_auto_yaml(tmp_path: Path):
    settings, _ = _prep(tmp_path, "missing_cfg.db")
    _, db_mgr, _ = bootstrap_system(settings)

    with db_mgr.session() as db:
        snap = db.query(ConfigSnapshot).filter(ConfigSnapshot.status == "ACTIVE").one()
        snap.status = "SUPERSEDED"

    r2, _, _ = bootstrap_system(settings)
    assert r2.status == "RECOVERY_REQUIRED"
    assert "active_config_snapshot" in r2.missing_states


def test_r2_p0_01_incomplete_db_without_marker_detected(tmp_path: Path):
    settings, _ = _prep(tmp_path, "incomplete_no_marker.db")
    _, db_mgr, _ = bootstrap_system(settings)

    with db_mgr.session() as db:
        # 删除 marker 且删掉 A_SPOT KillSwitch，模拟不完整老库
        db.query(SystemBootstrapState).delete()
        db.query(KillSwitchState).filter(KillSwitchState.scope == "A_SPOT").delete()

    r2, _, _ = bootstrap_system(settings)
    assert r2.status == "RECOVERY_REQUIRED"
    assert r2.bootstrap_phase == BootstrapPhase.INCOMPLETE_STATE
    assert "kill_switch:A_SPOT" in r2.missing_states


def test_r2_p0_01_legacy_phase1_upgrade_compatibility(tmp_path: Path):
    settings, cfg = _prep(tmp_path, "legacy_upgrade.db")
    _, db_mgr, _ = bootstrap_system(settings)

    # 移除 SystemBootstrapState 模拟刚从原始 PHASE 1 升级上来的完整库
    with db_mgr.session() as db:
        db.query(SystemBootstrapState).delete()
        acc_a = db.get(PaperAccount, "A_SPOT")
        assert acc_a is not None
        acc_a.current_equity = Decimal("9950.00000000")

    r2, db_mgr2, _ = bootstrap_system(settings)
    assert r2.status == "READY"
    assert r2.bootstrap_phase == BootstrapPhase.NORMAL_RESTART
    with db_mgr2.session() as db:
        assert db.get(SystemBootstrapState, "GLOBAL") is not None
        assert db.get(PaperAccount, "A_SPOT").current_equity == Decimal("9950.00000000")
