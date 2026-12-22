"""P1-03 审计并发一致性、事务回滚、幂等 event_id 与链尾验证测试。"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config

from core.bootstrap import bootstrap_system
from core.logging_audit import AuditService
from core.security import ActorRole
from core.settings import AppSettings
from core.types import TraceContext


def _init_audit_db(tmp_path: Path):
    db_url = f"sqlite+pysqlite:///{tmp_path / 'p1_03.db'}"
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
    return db_mgr


def test_p1_03_concurrent_writes_and_idempotency(tmp_path: Path):
    db_mgr = _init_audit_db(tmp_path)

    # 多线程并发写入 12 条审计记录
    def write_one(idx: int):
        with db_mgr.session(immediate=True) as db:
            AuditService.append(
                db,
                event_type="CONCURRENT_TEST",
                actor_role=ActorRole.SYSTEM_CORE.value,
                actor_id=f"worker_{idx}",
                action="TEST_ACTION",
                resource_type="test",
                resource_id=f"res_{idx}",
                trace=TraceContext(),
                detail={"idx": idx},
            )

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(write_one, range(12)))

    with db_mgr.session() as db:
        ok, bad = AuditService.verify_chain(db)
        assert ok is True and bad is None
        tail_ok, tail_bad = AuditService.verify_tail(db, window=10)
        assert tail_ok is True and tail_bad is None

        # 重复 event_id 幂等处理，不产生重复序号或错误
        fixed_trace = TraceContext(event_id="evt_idempotent_fixed")
        r1 = AuditService.append(
            db,
            event_type="IDEMPOTENT_TEST",
            actor_role=ActorRole.SYSTEM_CORE.value,
            actor_id="w",
            action="ACT",
            resource_type="t",
            resource_id="1",
            trace=fixed_trace,
        )
        r2 = AuditService.append(
            db,
            event_type="IDEMPOTENT_TEST",
            actor_role=ActorRole.SYSTEM_CORE.value,
            actor_id="w",
            action="ACT",
            resource_type="t",
            resource_id="1",
            trace=fixed_trace,
        )
        assert r1.audit_id == r2.audit_id
        assert r1.seq_no == r2.seq_no


def test_p1_03_failed_transaction_rolls_back_audit_cleanly(tmp_path: Path):
    db_mgr = _init_audit_db(tmp_path)
    with db_mgr.session() as db:
        cnt_before = AuditService.count(db)

    with pytest.raises(RuntimeError, match="biz_fail"):
        with db_mgr.session() as db:
            AuditService.append(
                db,
                event_type="SHOULD_ROLLBACK",
                actor_role=ActorRole.SYSTEM_CORE.value,
                actor_id="w",
                action="ACT",
                resource_type="t",
                resource_id="1",
                trace=TraceContext(),
            )
            raise RuntimeError("biz_fail")

    with db_mgr.session() as db:
        assert AuditService.count(db) == cnt_before
        ok, bad = AuditService.verify_chain(db)
        assert ok is True and bad is None
