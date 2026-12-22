"""CI 专用：核对 PostgreSQL 隔离恢复目标库的迁移版本与全部业务状态。"""

from __future__ import annotations

import os
from decimal import Decimal

from sqlalchemy import text

from core.config_service import ConfigService
from core.database import DatabaseManager
from core.logging_audit import AuditService
from core.models import PaperAccount, RiskBudgetSnapshot
from risk.kill_switch.service import KillSwitchService


def main() -> int:
    db_url = os.environ["RESTORE_VERIFY_URL"]
    mgr = DatabaseManager(db_url)
    with mgr.session() as db:
        # 1. 核对 Alembic 迁移版本为 head (f6a7b8c9d0e1)
        rev = db.execute(text("SELECT version_num FROM alembic_version")).scalar_one()
        assert rev == "f6a7b8c9d0e1", f"unexpected alembic_version: {rev}"

        # 2. 核对账户权益与历史高点
        a = db.get(PaperAccount, "A_SPOT")
        b = db.get(PaperAccount, "B_PERP")
        c = db.get(PaperAccount, "C_PORTFOLIO")
        assert a and b and c
        assert a.current_equity == Decimal("9875.25000000")
        assert a.peak_equity == Decimal("10320.50000000")
        assert b.current_equity == Decimal("10125.75000000")
        assert b.peak_equity == Decimal("10250.00000000")
        assert c.current_equity == Decimal("10000.00000000")

        # 3. 核对配置历史与 ACTIVE 配置
        assert ConfigService.count_all_snapshots(db) == 1
        active_cfg = ConfigService.get_active_snapshot(db)
        assert active_cfg is not None and active_cfg.version_num == 1

        # 4. 核对熔断状态、审计链与预算快照
        assert KillSwitchService.is_blocked(db, "A_SPOT") is True
        assert KillSwitchService.is_blocked(db, "B_PERP") is False
        ok, bad = AuditService.verify_chain(db)
        assert ok is True and bad is None
        assert db.query(RiskBudgetSnapshot).count() == 3

    mgr.engine.dispose()
    print("PG_BACKUP_RESTORE_VERIFY_OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
