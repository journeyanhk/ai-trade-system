"""P1-04 生产凭据校验、脱敏公开健康接口、/ui 鉴权及 P1-05 只读无副作用测试。"""

from __future__ import annotations

from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from fastapi.testclient import TestClient

from api.app import create_app
from core.bootstrap import bootstrap_system
from core.logging_audit import AuditService
from core.models import ConfigSnapshot, PaperAccount, SystemHeartbeat
from core.settings import AppSettings, InsecureConfigurationError


def test_p1_04_production_rejects_default_credentials():
    with pytest.raises(InsecureConfigurationError, match="ADMIN_API_TOKEN"):
        AppSettings(
            app_env="production",
            trading_mode="paper",
            admin_api_token="change_me_in_production",
        )

    with pytest.raises(InsecureConfigurationError, match="PostgreSQL"):
        AppSettings(
            app_env="production",
            trading_mode="paper",
            admin_api_token="strong_random_token_1234567890",
            database_url="postgresql+psycopg://aitrader:aitrader_dev_pass@postgres:5432/aitradersys",
        )

    # 强凭据在 production 下通过
    ok = AppSettings(
        app_env="production",
        trading_mode="paper",
        admin_api_token="strong_random_token_1234567890",
        database_url="postgresql+psycopg://aitrader:SuperStrongPgPass_2026!@postgres:5432/aitradersys",
    )
    assert ok.app_env == "production"


def test_p1_05_readiness_503_and_readonly_queries_have_no_side_effects(tmp_path: Path):
    db_url = f"sqlite+pysqlite:///{tmp_path / 'readonly.db'}"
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
        admin_api_token="test_secret_token",
    )

    # 未 bootstrap 前：create_app 不得隐式初始化，/readiness 必须返回 503，/health 不泄露堆栈
    app_uninit = create_app(settings, run_bootstrap=False)
    client_uninit = TestClient(app_uninit)
    assert client_uninit.get("/health").status_code == 200
    r_uninit = client_uninit.get("/readiness")
    assert r_uninit.status_code == 503
    assert r_uninit.json()["infrastructure_ready"] is False

    # 显式 bootstrap 后再检查只读查询无副作用
    _, db_mgr, _ = bootstrap_system(settings)
    with db_mgr.session() as db:
        audit_cnt_before = AuditService.count(db)
        acc_cnt_before = db.query(PaperAccount).count()
        cfg_cnt_before = db.query(ConfigSnapshot).count()
        hb_before = db.get(SystemHeartbeat, "core_platform").last_heartbeat_at

    client = TestClient(create_app(settings, run_bootstrap=False))
    headers = {"Authorization": "Bearer test_secret_token"}
    assert client.get("/readiness").status_code == 200
    assert client.get("/status", headers=headers).status_code == 200
    assert client.get("/accounts", headers=headers).status_code == 200
    assert client.get("/ui", headers=headers).status_code == 200

    with db_mgr.session() as db:
        assert AuditService.count(db) == audit_cnt_before
        assert db.query(PaperAccount).count() == acc_cnt_before
        assert db.query(ConfigSnapshot).count() == cfg_cnt_before
        assert db.get(SystemHeartbeat, "core_platform").last_heartbeat_at == hb_before
