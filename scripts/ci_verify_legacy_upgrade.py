"""CI 专用：在原始 PHASE 1 (a8d8de4e9b06) 迁移数据库上写入代表性状态并升级至 head 验证兼容。"""

from __future__ import annotations

import os
import subprocess
import sys
from decimal import Decimal
from pathlib import Path

from core.config_schema import load_and_validate_config_dir
from core.database import DatabaseManager
from core.models import ConfigSnapshot, KillSwitchState, PaperAccount, RiskBudgetSnapshot
from core.time_utils import shanghai_trading_day, utc_now
from core.types import new_id
from risk.kill_switch.service import KillSwitchService


def main() -> int:
    legacy_url = os.environ["LEGACY_URL"]
    env = os.environ.copy()
    env["DATABASE_URL"] = legacy_url

    print("[1/5] Upgrading legacy DB to initial revision a8d8de4e9b06...")
    subprocess.run(["alembic", "upgrade", "a8d8de4e9b06"], env=env, check=True)

    print("[2/5] Seeding representative PHASE 1 state...")
    mgr = DatabaseManager(legacy_url)
    bundle = load_and_validate_config_dir(Path("./config"))
    now = utc_now()
    day = shanghai_trading_day(now)
    with mgr.session() as db:
        db.add(
            ConfigSnapshot(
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
            ("A_SPOT", Decimal("9875.25"), Decimal("10320.50")),
            ("B_PERP", Decimal("10125.75"), Decimal("10250.00")),
            ("C_PORTFOLIO", Decimal("10000.00"), Decimal("10000.00")),
        ]:
            db.add(
                PaperAccount(
                    account_id=aid,
                    name=aid,
                    market_type="spot" if aid == "A_SPOT" else "perp",
                    initial_equity=Decimal("10000"),
                    current_equity=eq,
                    peak_equity=pk,
                    daily_start_equity=Decimal("10000"),
                    daily_cutoff_date_shanghai=day,
                    allow_short=(aid != "A_SPOT"),
                    default_leverage=Decimal("1"),
                    is_active=True,
                    created_at=now,
                    updated_at=now,
                )
            )
            db.add(
                RiskBudgetSnapshot(
                    snapshot_id=new_id("rbs"),
                    account_id=aid,
                    total_budget_ratio=Decimal("0.01"),
                    reserved_ratio=Decimal("0"),
                    used_ratio=Decimal("0"),
                    available_ratio=Decimal("0.01"),
                    created_at=now,
                )
            )
        for sc in ["GLOBAL", "A_SPOT", "B_PERP", "C_PORTFOLIO"]:
            db.add(
                KillSwitchState(
                    switch_id=new_id("ks"),
                    scope=sc,
                    is_active=(sc == "A_SPOT"),
                    trigger_level="DAILY_BREAKER_2PCT" if sc == "A_SPOT" else "NORMAL",
                    reason="legacy active" if sc == "A_SPOT" else None,
                    requires_human_reset=True,
                    updated_at=now,
                )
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
