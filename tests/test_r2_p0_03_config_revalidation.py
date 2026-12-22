"""R2-P0-03 配置发布前完整重校验、作用域版本号唯一性及初始化/人工身份区分测试。"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from pydantic import ValidationError

from core.bootstrap import bootstrap_system
from core.config_service import ConfigService
from core.models import ApprovalRequest
from core.security import ActorRole
from core.settings import AppSettings, LiveTradingForbiddenError
from core.types import TraceContext


def _setup(tmp_path: Path):
    db_url = f"sqlite+pysqlite:///{tmp_path / 'r2_p0_03.db'}"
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
        admin_api_token="test_token_1234567890",
    )
    res, db_mgr, _ = bootstrap_system(settings)
    return res, db_mgr


def test_r2_p0_03_bootstrap_vs_human_approved_identity(tmp_path: Path):
    res, db_mgr = _setup(tmp_path)
    assert res.active_config is not None
    with db_mgr.session() as db:
        v1 = ConfigService.get_active_snapshot(db)
        assert v1 is not None
        assert v1.approved_by == "SYSTEM_BOOTSTRAP"
        assert db.query(ApprovalRequest).count() == 0

        b2 = res.active_config.model_copy(deep=True)
        b2.risk.risk_limits.default_risk_per_trade_ratio = Decimal("0.003000")
        v2 = ConfigService.apply_approved_bundle(
            db,
            bundle=b2,
            actor_role=ActorRole.HUMAN_ADMIN,
            actor_id="alice",
            is_human_approved=True,
            change_reason="人工审批调高默认风险至 0.30%",
            trace=TraceContext(),
        )
        assert v2.approved_by == "HUMAN_APPROVED:alice"
        assert db.query(ApprovalRequest).count() == 1


def test_r2_p0_03_mutated_bundle_revalidated_before_publish(tmp_path: Path):
    res, db_mgr = _setup(tmp_path)
    assert res.active_config is not None

    # 构造后直接篡改对象属性绕过初始构造校验
    mutated = res.active_config.model_copy(deep=True)
    mutated.risk.risk_limits.max_risk_per_trade_ratio = Decimal("0.20")

    with pytest.raises((ValidationError, ValueError)):
        with db_mgr.session() as db:
            ConfigService.apply_approved_bundle(
                db,
                bundle=mutated,
                actor_role=ActorRole.HUMAN_ADMIN,
                actor_id="alice",
                is_human_approved=True,
                change_reason="should fail revalidation",
                trace=TraceContext(),
            )

    # 失败后旧 ACTIVE v1 保持不变，且未写入错误审批记录
    with db_mgr.session() as db:
        active = ConfigService.get_active_snapshot(db)
        assert active is not None and active.version_num == 1
        assert db.query(ApprovalRequest).count() == 0


def test_r2_p0_03_scope_version_uniqueness_allows_independent_scopes(tmp_path: Path):
    res, db_mgr = _setup(tmp_path)
    assert res.active_config is not None
    with db_mgr.session() as db:
        snap_other = ConfigService.apply_approved_bundle(
            db,
            bundle=res.active_config,
            actor_role=ActorRole.HUMAN_ADMIN,
            actor_id="alice",
            is_human_approved=True,
            change_reason="独立作用域 v1",
            trace=TraceContext(),
            scope="SIM_TEST_SCOPE",
        )
        assert snap_other.version_num == 1
        assert ConfigService.get_active_snapshot(db, scope="GLOBAL").version_num == 1
        assert ConfigService.get_active_snapshot(db, scope="SIM_TEST_SCOPE").version_num == 1
