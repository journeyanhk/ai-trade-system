"""CI 专用：在原始 PHASE 1 (a8d8de4e9b06) 迁移数据库上写入代表性状态并升级至 head 验证兼容。"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from decimal import Decimal
from pathlib import Path

from sqlalchemy import JSON, String, Integer, Text, column, insert, table, text
from core.database import UTCDatetime

from core.config_schema import load_and_validate_config_dir
from core.database import DatabaseManager
from core.models import PaperAccount
from core.time_utils import shanghai_trading_day, utc_now
from core.types import new_id
from risk.kill_switch.service import KillSwitchService


def main() -> int:
    legacy_url = os.environ["LEGACY_URL"]
    env = os.environ.copy()
    env["DATABASE_URL"] = legacy_url

    print("[1/5] Upgrading legacy DB to initial revision a8d8de4e9b06...")
    subprocess.run(["alembic", "upgrade", "a8d8de4e9b06"], env=env, check=True)

    print("[2/5] Seeding representative PHASE 1 state using a8d8de4e9b06 schema...")
    mgr = DatabaseManager(legacy_url)
    bundle = load_and_validate_config_dir(Path("./config"))
    now = utc_now()
    day = shanghai_trading_day(now)
    with mgr.session() as db:
        legacy_cfg_table = table(
            "config_snapshots",
            column("config_version_id", String),
            column("version_num", Integer),
            column("config_hash", String),
            column("payload_json", JSON),
            column("status", String),
            column("change_reason", Text),
            column("approved_by", String),
            column("approved_at", UTCDatetime),
            column("effective_at", UTCDatetime),
            column("created_at", UTCDatetime),
        )
        db.execute(
            insert(legacy_cfg_table).values(
                config_version_id="cfg_legacy_1",
                version_num=1,
                config_hash=bundle.compute_hash(),
                payload_json=bundle.model_dump(mode="json"),
                status="ACTIVE",
                change_reason="legacy phase1",
                approved_by="SYSTEM_BOOTSTRAP",
                approved_at=now,
                effective_at=now,
                created_at=now,
            )
        )
        for aid, eq, pk in [
            ("A_SPOT", "9875.25000000", "10320.50000000"),
            ("B_PERP", "10125.75000000", "10250.00000000"),
            ("C_PORTFOLIO", "10000.00000000", "10000.00000000"),
        ]:
            db.execute(
                text(
                    """
                    INSERT INTO paper_accounts (
                        account_id, name, market_type, initial_equity, current_equity, peak_equity,
                        daily_start_equity, daily_cutoff_date_shanghai, allow_short, default_leverage,
                        margin_mode, is_active, created_at, updated_at
                    ) VALUES (
                        :aid, :name, :mtype, :init_eq, :cur_eq, :pk_eq,
                        :day_eq, :day_dt, :short, :lev, :mm, :active, :cre, :upd
                    )
                    """
                ),
                {
                    "aid": aid,
                    "name": aid,
                    "mtype": "spot" if aid == "A_SPOT" else "perp",
                    "init_eq": "10000.00000000",
                    "cur_eq": eq,
                    "pk_eq": pk,
                    "day_eq": "10000.00000000",
                    "day_dt": day,
                    "short": aid != "A_SPOT",
                    "lev": "1.000000",
                    "mm": "isolated" if aid == "B_PERP" else None,
                    "active": True,
                    "cre": now,
                    "upd": now,
                },
            )
            db.execute(
                text(
                    """
                    INSERT INTO risk_budget_snapshots (
                        snapshot_id, account_id, total_budget_ratio, reserved_ratio,
                        used_ratio, available_ratio, created_at
                    ) VALUES (:sid, :aid, :tot, :res, :used, :avail, :cre)
                    """
                ),
                {
                    "sid": new_id("rbs"),
                    "aid": aid,
                    "tot": "0.010000",
                    "res": "0.000000",
                    "used": "0.000000",
                    "avail": "0.010000",
                    "cre": now,
                },
            )
        for sc in ["GLOBAL", "A_SPOT", "B_PERP", "C_PORTFOLIO"]:
            db.execute(
                text(
                    """
                    INSERT INTO kill_switch_states (
                        switch_id, scope, is_active, trigger_level, reason,
                        requires_human_reset, updated_at
                    ) VALUES (:kid, :sc, :act, :lvl, :rsn, :req, :upd)
                    """
                ),
                {
                    "kid": new_id("ks"),
                    "sc": sc,
                    "act": sc == "A_SPOT",
                    "lvl": "DAILY_BREAKER_2PCT" if sc == "A_SPOT" else "NORMAL",
                    "rsn": "legacy active" if sc == "A_SPOT" else None,
                    "req": True,
                    "upd": now,
                },
            )
    mgr.engine.dispose()

    print("[3/5] Upgrading legacy DB to Alembic head...")
    subprocess.run(["alembic", "upgrade", "head"], env=env, check=True)

    print("[4/5] Running bootstrap, readiness, status...")
    subprocess.run([sys.executable, "cli.py", "bootstrap"], env=env, check=True)
    subprocess.run([sys.executable, "cli.py", "readiness"], env=env, check=True)
    subprocess.run([sys.executable, "cli.py", "status"], env=env, check=True)

    print("[5/5] Verifying legacy data preservation...")
    mgr2 = DatabaseManager(legacy_url)
    with mgr2.session() as db:
        assert db.get(PaperAccount, "A_SPOT").current_equity == Decimal("9875.25000000")
        assert db.get(PaperAccount, "A_SPOT").peak_equity == Decimal("10320.50000000")
        assert db.get(PaperAccount, "B_PERP").current_equity == Decimal("10125.75000000")
        assert KillSwitchService.is_blocked(db, "A_SPOT") is True
        assert KillSwitchService.is_blocked(db, "B_PERP") is False
    mgr2.engine.dispose()
    print("LEGACY_UPGRADE_VERIFY_OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
