"""P1-07 隔离临时库备份与恢复演练测试（绝不触碰运行库）。"""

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
