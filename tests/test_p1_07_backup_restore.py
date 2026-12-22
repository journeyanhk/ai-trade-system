"""P1-07 & R3-02 隔离临时库备份恢复演练与禁止自动选容器参数校验测试。"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

from alembic import command
from alembic.config import Config

from core.bootstrap import bootstrap_system
from core.settings import AppSettings


def test_p1_07_isolated_backup_restore_and_overwrite_protection(tmp_path: Path):
    src_db = tmp_path / "src.db"
    db_url = f"sqlite+pysqlite:///{src_db}"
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
    bootstrap_system(settings)

    backup_dir = tmp_path / "backups"
    env = os.environ.copy()
    env["BACKUP_MODE"] = "sqlite"
    env["SQLITE_DB_PATH"] = str(src_db)

    res_bak = subprocess.run(
        ["bash", "scripts/backup_db.sh", str(backup_dir)],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "BACKUP_OK:" in res_bak.stdout
    bak_file = res_bak.stdout.strip().split("BACKUP_OK:", 1)[1]
    assert Path(f"{bak_file}.sha256").exists()

    # 1. 非空目标保护：恢复到已存在的目标库且未传 --force 时必须失败 (exit 5)
    target_db = tmp_path / "restored.db"
    target_db.write_text("non-empty", encoding="utf-8")
    env_restore = os.environ.copy()
    env_restore["RESTORE_MODE"] = "sqlite"
    env_restore["SQLITE_DB_PATH"] = str(target_db)

    res_blocked = subprocess.run(
        ["bash", "scripts/restore_db.sh", bak_file],
        env=env_restore,
        capture_output=True,
        text=True,
    )
    assert res_blocked.returncode == 5
    assert "非空目标保护" in res_blocked.stderr

    # 2. 传入 --force 后成功恢复并核对 3 个账户存在
    res_ok = subprocess.run(
        ["bash", "scripts/restore_db.sh", bak_file, "--force"],
        env=env_restore,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "RESTORE_OK:sqlite:accounts=3" in res_ok.stdout


def test_r3_02_reject_missing_or_unknown_mode_and_incomplete_container_params(tmp_path: Path):
    dummy_bak = tmp_path / "dummy.gz"
    dummy_bak.write_bytes(b"")

    clean_env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin")}

    # 1. 未指定模式直接拒绝
    r1 = subprocess.run(["bash", "scripts/backup_db.sh", str(tmp_path)], env=clean_env, capture_output=True, text=True)
    assert r1.returncode == 1
    assert "BACKUP_MODE" in r1.stderr

    r2 = subprocess.run(["bash", "scripts/restore_db.sh", str(dummy_bak)], env=clean_env, capture_output=True, text=True)
    assert r2.returncode == 1
    assert "RESTORE_MODE" in r2.stderr

    # 2. 未知模式或未知参数直接拒绝
    r3 = subprocess.run(
        ["bash", "scripts/backup_db.sh", str(tmp_path)],
        env={**clean_env, "BACKUP_MODE": "auto"},
        capture_output=True,
        text=True,
    )
    assert r3.returncode == 1

    r4 = subprocess.run(
        ["bash", "scripts/restore_db.sh", "--unknown-flag", str(dummy_bak)],
        env={**clean_env, "RESTORE_MODE": "sqlite"},
        capture_output=True,
        text=True,
    )
    assert r4.returncode == 1

    # 3. pg_container 缺少 POSTGRES_DB / POSTGRES_USER 时拒绝
    r5 = subprocess.run(
        ["bash", "scripts/backup_db.sh", str(tmp_path)],
        env={**clean_env, "BACKUP_MODE": "pg_container", "PG_CONTAINER": "some_pg"},
        capture_output=True,
        text=True,
    )
    assert r5.returncode == 2
    assert "POSTGRES_DB" in r5.stderr

    # 4. pg_url 缺少 PG_DATABASE_URL 时拒绝
    r6 = subprocess.run(
        ["bash", "scripts/backup_db.sh", str(tmp_path)],
        env={**clean_env, "BACKUP_MODE": "pg_url"},
        capture_output=True,
        text=True,
    )
    assert r6.returncode == 2
    assert "PG_DATABASE_URL" in r6.stderr
