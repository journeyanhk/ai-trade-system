"""P1-06 四类数据区域权限边界、Validation Runner 与 AI Verifier 分离及访问审计测试。"""

from __future__ import annotations

from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config

from core.bootstrap import bootstrap_system
from core.models import HoldoutAccessLog
from core.security import ActorRole, DataAccessScope, DataZone, PermissionGuard, SecurityViolationError
from core.settings import AppSettings


def test_p1_06_data_zone_access_matrix_and_audit_logging(tmp_path: Path):
    db_url = f"sqlite+pysqlite:///{tmp_path / 'p1_06.db'}"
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
    _, db_mgr, _ = bootstrap_system(settings)

    # 研究 Agent 可以读取 Historical Research / Live Observation
    PermissionGuard.assert_data_zone_access(ActorRole.HUNTER_AGENT, DataZone.HISTORICAL_RESEARCH)
    PermissionGuard.assert_data_zone_access(ActorRole.HUNTER_AGENT, DataZone.LIVE_OBSERVATION)
    PermissionGuard.assert_data_zone_access(ActorRole.STRATEGIST_AGENT, DataZone.FORWARD_VALIDATION)

    with db_mgr.session() as db:
        # 1. AI Verifier 读取原始封存集 -> 拒绝并记录 allowed=False
        with pytest.raises(SecurityViolationError):
            PermissionGuard.check_and_audit_holdout_access(
                db,
                holdout_id="holdout_btc_2026",
                role=ActorRole.VERIFIER_AGENT,
                actor_id="verifier_ai_1",
                scope=DataAccessScope.RAW_DATASET,
            )

        # 2. AI Verifier 读取聚合审查报告 -> 允许并记录 allowed=True
        PermissionGuard.check_and_audit_holdout_access(
            db,
            holdout_id="holdout_btc_2026",
            role=ActorRole.VERIFIER_AGENT,
            actor_id="verifier_ai_1",
            scope=DataAccessScope.AGGREGATED_REVIEW_REPORT,
        )

        # 3. 确定性 Validation Runner 读取原始封存集 -> 允许并记录 allowed=True
        PermissionGuard.check_and_audit_holdout_access(
            db,
            holdout_id="holdout_btc_2026",
            role=ActorRole.VALIDATION_RUNNER,
            actor_id="runner_det_1",
            scope=DataAccessScope.RAW_DATASET,
        )

    with db_mgr.session() as db:
        logs = db.query(HoldoutAccessLog).order_by(HoldoutAccessLog.accessed_at.asc()).all()
        assert len(logs) == 3
        assert logs[0].allowed is False and logs[0].actor_role == "VERIFIER_AGENT"
        assert logs[1].allowed is True and logs[1].actor_role == "VERIFIER_AGENT"
        assert logs[2].allowed is True and logs[2].actor_role == "VALIDATION_RUNNER"
