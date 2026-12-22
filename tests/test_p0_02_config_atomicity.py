"""P0-02 配置原子性、数据库部分唯一约束、审批一致性与回滚回归测试。"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy.exc import IntegrityError

from core.bootstrap import bootstrap_system
from core.config_service import ConfigIntegrityError, ConfigService
from core.models import ConfigSnapshot
from core.security import ActorRole, SecurityViolationError
from core.settings import AppSettings
from core.time_utils import utc_now
from core.types import TraceContext


def _setup_db(tmp_path: Path):
    db_file = tmp_path / "p0_02.db"
    db_url = f"sqlite+pysqlite:///{db_file}"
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
    return settings, cfg


def test_p0_02_db_unique_active_constraint_blocks_duplicate_active(tmp_path: Path):
    settings, _ = _setup_db(tmp_path)
    res, db_mgr, _ = bootstrap_system(settings)
    assert res.config_version_num == 1

    # 绕过服务层直接向数据库插入第二条 status='ACTIVE' 记录，应触发数据库级 IntegrityError
    with pytest.raises(IntegrityError):
        with db_mgr.session() as db:
            now = utc_now()
            db.add(
                ConfigSnapshot(
                    config_version_id="cfg_dup",
                    scope="GLOBAL",
                    version_num=99,
                    config_hash="0" * 64,
                    payload_json={},
                    status="ACTIVE",
                    change_reason="illegal duplicate active",
                    approved_by="attacker",
                    approved_at=now,
                    effective_at=now,
                    created_at=now,
                )
            )


def test_p0_02_transaction_rollback_preserves_old_active_on_failure(tmp_path: Path, monkeypatch):
    settings, _ = _setup_db(tmp_path)
    res, db_mgr, _ = bootstrap_system(settings)
    assert res.active_config is not None

    # 模拟审计写入阶段抛出异常，验证旧 ACTIVE 未失效、新版本未残留
    from core import logging_audit

    def boom(*args, **kwargs):
        raise RuntimeError("simulated audit failure")

    monkeypatch.setattr(logging_audit.AuditService, "append", boom)

    with pytest.raises(RuntimeError, match="simulated audit failure"):
        with db_mgr.session() as db:
            bundle2 = res.active_config.model_copy(deep=True)
            bundle2.risk.risk_limits.default_risk_per_trade_ratio = Decimal("0.003000")
            ConfigService.apply_approved_bundle(
                db,
                bundle=bundle2,
                actor_role=ActorRole.HUMAN_ADMIN,
                actor_id="admin_1",
                is_human_approved=True,
                change_reason="should rollback",
                trace=TraceContext(),
            )

    with db_mgr.session() as db:
        active = ConfigService.get_active_snapshot(db)
        assert active is not None
        assert active.version_num == 1
        assert ConfigService.count_all_snapshots(db) == 1


def test_p0_02_initialized_db_without_active_refuses_auto_yaml_bootstrap(tmp_path: Path):
    settings, _ = _setup_db(tmp_path)
    _, db_mgr, _ = bootstrap_system(settings)

    # 将唯一的 v1 改为 SUPERSEDED，使数据库处于已初始化但无 ACTIVE 状态
    with db_mgr.session() as db:
        snap = ConfigService.get_active_snapshot(db)
        assert snap is not None
        snap.status = "SUPERSEDED"

    # 再次启动时禁止自动将本地 YAML 激活为人工审批结果
    with db_mgr.session() as db:
        with pytest.raises(ConfigIntegrityError, match="缺少 ACTIVE 配置"):
            ConfigService.bootstrap_initial_config(
                db,
                config_dir=Path("./config"),
                approved_by="human_admin",
                trace=TraceContext(),
            )


def test_p0_02_unapproved_or_tampered_config_rejected(tmp_path: Path):
    settings, _ = _setup_db(tmp_path)
    res, db_mgr, _ = bootstrap_system(settings)
    assert res.active_config is not None

    with db_mgr.session() as db:
        with pytest.raises(SecurityViolationError):
            ConfigService.apply_approved_bundle(
                db,
                bundle=res.active_config,
                actor_role=ActorRole.HUMAN_ADMIN,
                actor_id="admin_1",
                is_human_approved=False,
                change_reason="unapproved",
                trace=TraceContext(),
            )

        # 篡改配置哈希校验应报错
        snap = ConfigService.get_active_snapshot(db)
        assert snap is not None
        snap.config_hash = "f" * 64
        db.flush()

        with pytest.raises(ConfigIntegrityError, match="哈希校验失败"):
            ConfigService.get_active_snapshot(db)
