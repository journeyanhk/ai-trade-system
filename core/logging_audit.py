"""结构化日志与防篡改链式审计日志服务。"""

from __future__ import annotations

import hashlib
import json
import logging
from pathlib import Path
from typing import Any

import structlog
from sqlalchemy import desc, func, select, text
from sqlalchemy.orm import Session

from core.models import AuditChainHead, AuditLog
from core.time_utils import utc_now
from core.types import TraceContext, new_id

GENESIS_HASH = "0" * 64


def setup_structured_logging(log_dir: Path, level: str = "INFO") -> None:
    """配置 structlog 输出结构化 JSON 日志到 logs/system.jsonl。"""
    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / "system.jsonl"

    root_logger = logging.getLogger()
    root_logger.handlers.clear()
    root_logger.setLevel(getattr(logging, level.upper(), logging.INFO))

    file_handler = logging.FileHandler(log_file, encoding="utf-8")
    stream_handler = logging.StreamHandler()
    root_logger.addHandler(file_handler)
    root_logger.addHandler(stream_handler)

    structlog.configure(
        processors=[
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.add_log_level,
            structlog.processors.JSONRenderer(ensure_ascii=False),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(
            getattr(logging, level.upper(), logging.INFO)
        ),
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )


def get_logger(name: str):
    return structlog.get_logger(name)


def _compute_record_hash(
    *,
    seq_no: int,
    event_type: str,
    actor_role: str,
    actor_id: str,
    action: str,
    resource_type: str,
    resource_id: str,
    trace_id: str,
    detail_json: dict[str, Any],
    prev_hash: str,
) -> str:
    payload = json.dumps(
        {
            "seq_no": seq_no,
            "event_type": event_type,
            "actor_role": actor_role,
            "actor_id": actor_id,
            "action": action,
            "resource_type": resource_type,
            "resource_id": resource_id,
            "trace_id": trace_id,
            "detail_json": detail_json,
            "prev_hash": prev_hash,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


class AuditService:
    """持久化防篡改审计日志。"""

    @staticmethod
    def append(
        db: Session,
        *,
        event_type: str,
        actor_role: str,
        actor_id: str,
        action: str,
        resource_type: str,
        resource_id: str,
        trace: TraceContext,
        detail: dict[str, Any] | None = None,
    ) -> AuditLog:
        detail_dict = detail or {}

        # 幂等去重：相同 event_id 已持久化则直接返回
        dup = db.execute(
            select(AuditLog).where(AuditLog.event_id == trace.event_id)
        ).scalar_one_or_none()
        if dup is not None:
            return dup

        # 事务级串行锁协调：SQLite 使用 IMMEDIATE 锁；PG 使用行锁 FOR UPDATE 锁定 audit_chain_head
        if db.bind and db.bind.dialect.name == "sqlite":
            # 若当前连接尚未持有写锁，先执行一次虚拟更新或利用 SQLite 写事务串行化
            head = db.execute(
                select(AuditChainHead).where(AuditChainHead.chain_id == "GLOBAL")
            ).scalar_one_or_none()
        else:
            db.execute(text("SELECT pg_advisory_xact_lock(9021001)"))
            head = db.execute(
                select(AuditChainHead)
                .where(AuditChainHead.chain_id == "GLOBAL")
                .with_for_update()
            ).scalar_one_or_none()

        if head is None:
            # 兼容尚未初始化 chain_head 的库，回退读取当前最大记录并创建 head
            last = db.execute(
                select(AuditLog).order_by(desc(AuditLog.seq_no)).limit(1)
            ).scalar_one_or_none()
            head = AuditChainHead(
                chain_id="GLOBAL",
                last_seq_no=0 if last is None else last.seq_no,
                last_hash=GENESIS_HASH if last is None else last.record_hash,
                updated_at=utc_now(),
            )
            db.add(head)
            db.flush()

        next_seq = head.last_seq_no + 1
        prev_hash = head.last_hash

        record_hash = _compute_record_hash(
            seq_no=next_seq,
            event_type=event_type,
            actor_role=actor_role,
            actor_id=actor_id,
            action=action,
            resource_type=resource_type,
            resource_id=resource_id,
            trace_id=trace.trace_id,
            detail_json=detail_dict,
            prev_hash=prev_hash,
        )

        row = AuditLog(
            audit_id=new_id("aud"),
            seq_no=next_seq,
            event_type=event_type,
            actor_role=actor_role,
            actor_id=actor_id,
            action=action,
            resource_type=resource_type,
            resource_id=resource_id,
            trace_id=trace.trace_id,
            correlation_id=trace.correlation_id,
            event_id=trace.event_id,
            account_id=trace.account_id,
            strategy_version_id=trace.strategy_version_id,
            config_version_id=trace.config_version_id,
            detail_json=detail_dict,
            prev_hash=prev_hash,
            record_hash=record_hash,
            created_at=utc_now(),
        )
        head.last_seq_no = next_seq
        head.last_hash = record_hash
        head.updated_at = utc_now()
        db.add(row)
        db.flush()

        get_logger("audit").info(
            "audit_recorded",
            audit_id=row.audit_id,
            seq_no=next_seq,
            event_type=event_type,
            actor_role=actor_role,
            action=action,
            resource_type=resource_type,
            resource_id=resource_id,
            **trace.to_dict(),
        )
        return row

    @staticmethod
    def verify_chain(db: Session) -> tuple[bool, int | None]:
        """校验审计日志链式哈希完整性，返回 (是否完整, 首个异常 seq_no)。"""
        rows = db.execute(select(AuditLog).order_by(AuditLog.seq_no.asc())).scalars().all()
        expected_prev = GENESIS_HASH
        for idx, row in enumerate(rows, start=1):
            if row.seq_no != idx or row.prev_hash != expected_prev:
                return False, row.seq_no
            recomputed = _compute_record_hash(
                seq_no=row.seq_no,
                event_type=row.event_type,
                actor_role=row.actor_role,
                actor_id=row.actor_id,
                action=row.action,
                resource_type=row.resource_type,
                resource_id=row.resource_id,
                trace_id=row.trace_id,
                detail_json=row.detail_json,
                prev_hash=row.prev_hash,
            )
            if recomputed != row.record_hash:
                return False, row.seq_no
            expected_prev = row.record_hash
        return True, None

    @staticmethod
    def verify_tail(db: Session, *, window: int = 20) -> tuple[bool, int | None]:
        """仅校验最近 window 条审计日志的链式哈希连续性，避免普通查询全量扫描。"""
        rows = list(
            db.execute(
                select(AuditLog).order_by(desc(AuditLog.seq_no)).limit(window)
            ).scalars().all()
        )
        if not rows:
            return True, None
        rows.reverse()  # 按 seq_no 升序
        for idx, row in enumerate(rows):
            if row.seq_no == 1 and row.prev_hash != GENESIS_HASH:
                return False, row.seq_no
            if idx > 0:
                prev_row = rows[idx - 1]
                if row.seq_no != prev_row.seq_no + 1 or row.prev_hash != prev_row.record_hash:
                    return False, row.seq_no
            recomputed = _compute_record_hash(
                seq_no=row.seq_no,
                event_type=row.event_type,
                actor_role=row.actor_role,
                actor_id=row.actor_id,
                action=row.action,
                resource_type=row.resource_type,
                resource_id=row.resource_id,
                trace_id=row.trace_id,
                detail_json=row.detail_json,
                prev_hash=row.prev_hash,
            )
            if recomputed != row.record_hash:
                return False, row.seq_no
        return True, None

    @staticmethod
    def count(db: Session) -> int:
        return db.execute(select(func.count()).select_from(AuditLog)).scalar_one()
