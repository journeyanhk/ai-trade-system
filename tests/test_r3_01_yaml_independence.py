"""R3-01 已初始化系统对本地 YAML 零强制依赖与非空异常库防误判测试 (A-F)。"""

from __future__ import annotations

import shutil
from decimal import Decimal
from pathlib import Path

import yaml
from alembic import command
from alembic.config import Config

from core.bootstrap import BootstrapPhase, bootstrap_system
from core.models import AuditLog, ConfigSnapshot
from core.readiness import OperationalReadinessService
from core.settings import AppSettings
from core.time_utils import utc_now


def _init_db(tmp_path: Path, name: str):
    db_url = f"sqlite+pysqlite:///{tmp_path / name}"
    cfg = Config("alembic.ini")
    cfg.set_main_option("sqlalchemy.url", db_url)
    command.upgrade(cfg, "head")
    cfg_dir = tmp_path / f"cfg_{name}"
    shutil.copytree("./config", cfg_dir)
    settings = AppSettings(
        trading_mode="paper",
        database_url=db_url,
        duckdb_path=tmp_path / f"{name}.duckdb",
        parquet_root=tmp_path / f"parquet_{name}",
        log_dir=tmp_path / f"logs_{name}",
        config_dir=cfg_dir,
        admin_api_token="test_token_1234567890",
    )
    return settings, cfg_dir


def test_r3_01_A_first_init_with_empty_db_and_valid_yaml(tmp_path: Path):
    settings, _ = _init_db(tmp_path, "case_a.db")
    res, _, _ = bootstrap_system(settings)
    assert res.bootstrap_phase == BootstrapPhase.FIRST_INITIALIZATION
    assert res.status == "READY"
    assert res.config_version_num == 1


def test_r3_01_B_modified_unapproved_yaml_ignored_on_restart(tmp_path: Path):
    settings, cfg_dir = _init_db(tmp_path, "case_b.db")
    res1, _, _ = bootstrap_system(settings)
    orig_hash = res1.config_hash

    # 修改本地未审批 YAML（合法但不同于数据库）
    risk_path = cfg_dir / "risk.yaml"
    data = yaml.safe_load(risk_path.read_text(encoding="utf-8"))
    data["risk_limits"]["default_risk_per_trade_ratio"] = "0.004000"
    risk_path.write_text(yaml.safe_dump(data), encoding="utf-8")

    res2, _, _ = bootstrap_system(settings)
    assert res2.bootstrap_phase == BootstrapPhase.NORMAL_RESTART
    assert res2.config_version_num == 1
    assert res2.config_hash == orig_hash
    assert res2.active_config.risk.risk_limits.default_risk_per_trade_ratio == Decimal("0.002500")


def test_r3_01_C_missing_yaml_still_recovers_from_db(tmp_path: Path):
    settings, cfg_dir = _init_db(tmp_path, "case_c.db")
    res1, _, _ = bootstrap_system(settings)

    # 删除整个本地业务 YAML 目录
    shutil.rmtree(cfg_dir)

    res2, db_mgr2, duck2 = bootstrap_system(settings)
    assert res2.bootstrap_phase == BootstrapPhase.NORMAL_RESTART
    assert res2.status == "READY"
    assert res2.config_hash == res1.config_hash
    rep = OperationalReadinessService.evaluate(settings=settings, db_mgr=db_mgr2, duck_store=duck2)
    assert rep.infrastructure_ready is True


def test_r3_01_D_corrupted_yaml_still_recovers_from_db(tmp_path: Path):
    settings, cfg_dir = _init_db(tmp_path, "case_d.db")
    res1, _, _ = bootstrap_system(settings)

    # 破坏本地 YAML 格式
    (cfg_dir / "risk.yaml").write_text(":::invalid_yaml:::[", encoding="utf-8")
    (cfg_dir / "rules.yaml").write_text("- not_a_dict", encoding="utf-8")

    res2, _, _ = bootstrap_system(settings)
    assert res2.bootstrap_phase == BootstrapPhase.NORMAL_RESTART
    assert res2.status == "READY"
    assert res2.config_hash == res1.config_hash


def test_r3_01_E_invalid_db_config_does_not_fallback_to_valid_yaml(tmp_path: Path):
    settings, _ = _init_db(tmp_path, "case_e.db")
    _, db_mgr, duck = bootstrap_system(settings)

    # 篡改数据库中的 ACTIVE 配置哈希使其失效（此时本地 YAML 依然完好）
    with db_mgr.session() as db:
        snap = db.query(ConfigSnapshot).filter(ConfigSnapshot.status == "ACTIVE").one()
        snap.config_hash = "bad_hash_" + "0" * 55

    res2, db_mgr2, _ = bootstrap_system(settings)
    assert res2.status == "RECOVERY_REQUIRED"
    assert res2.bootstrap_phase == BootstrapPhase.RECOVERY_REQUIRED
    assert any(m.startswith("config_integrity:") for m in res2.missing_states)

    rep = OperationalReadinessService.evaluate(settings=settings, db_mgr=db_mgr2, duck_store=duck)
    assert rep.infrastructure_ready is False
    assert rep.allow_new_risk is False


def test_r3_01_F_partial_db_with_audit_only_not_treated_as_empty_db(tmp_path: Path):
    settings, _ = _init_db(tmp_path, "case_f.db")
    from core.database import DatabaseManager

    db_mgr = DatabaseManager(settings.database_url)
    # 仅存在一条历史审计记录，而 config/accounts/kill_switch/marker 均为空
    with db_mgr.session() as db:
        now = utc_now()
        db.add(
            AuditLog(
                audit_id="aud_orphan",
                seq_no=1,
                event_type="OLD_EVENT",
                actor_role="SYSTEM_CORE",
                actor_id="old",
                action="OLD",
                resource_type="sys",
                resource_id="1",
                trace_id="trc_1",
                correlation_id="cor_1",
                event_id="evt_orphan_1",
                detail_json={},
                prev_hash="0" * 64,
                record_hash="a" * 64,
                created_at=now,
            )
        )

    res, _, _ = bootstrap_system(settings)
    assert res.status == "RECOVERY_REQUIRED"
    assert res.bootstrap_phase == BootstrapPhase.INCOMPLETE_STATE
    assert "active_config_snapshot" in res.missing_states
