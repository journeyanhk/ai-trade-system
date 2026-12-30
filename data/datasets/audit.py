"""PHASE 2.7 模块 H: 封存数据访问独立持久化审计（短事务、独立于调用方回滚、Fail-Closed）。"""

from __future__ import annotations

import sqlite3
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from core.security import ActorRole, SecurityViolationError
from data.datasets.models import require_utc

_AUDIT_READ_ALLOWED_ROLES = frozenset({ActorRole.SYSTEM_CORE, ActorRole.HUMAN_ADMIN})


class HoldoutAuditWriteError(RuntimeError):
    """审计写入失败时必须阻止返回任何受保护封存数据（Fail-Closed）。"""


@dataclass(frozen=True)
class HoldoutAccessEvent:
    access_event_id: str
    actor_identity: str
    actor_role: str
    request_time: datetime
    resource_identity: str
    purpose: str
    decision: str  # ALLOW | DENY
    reason: str
    approval_id: str | None
    correlation_id: str
    simulated_decision_time: datetime | None = None


class HoldoutAccessAuditor:
    """独立短事务封存访问审计存储（禁止普通 AI 读/改/删敏感审计日志）。"""

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        con = sqlite3.connect(str(self.db_path), timeout=30.0)
        con.execute("PRAGMA journal_mode=WAL")
        return con

    def _init_schema(self) -> None:
        con = self._connect()
        try:
            con.executescript(
                """
                CREATE TABLE IF NOT EXISTS holdout_access_audit (
                    access_event_id TEXT PRIMARY KEY,
                    actor_identity TEXT NOT NULL,
                    actor_role TEXT NOT NULL,
                    request_time TEXT NOT NULL,
                    resource_identity TEXT NOT NULL,
                    purpose TEXT NOT NULL,
                    decision TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    approval_id TEXT,
                    correlation_id TEXT NOT NULL,
                    simulated_decision_time TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_holdout_audit_time
                    ON holdout_access_audit(request_time DESC);
                """
            )
            cols = {r[1] for r in con.execute("PRAGMA table_info(holdout_access_audit)").fetchall()}
            if "simulated_decision_time" not in cols:
                con.execute("ALTER TABLE holdout_access_audit ADD COLUMN simulated_decision_time TEXT")
            con.commit()
        finally:
            con.close()

    def record_access(
        self,
        *,
        actor_identity: str,
        actor_role: ActorRole | str,
        request_time: datetime,
        resource_identity: str,
        purpose: str,
        decision: str,
        reason: str,
        approval_id: str | None = None,
        correlation_id: str | None = None,
        simulated_decision_time: datetime | None = None,
    ) -> HoldoutAccessEvent:
        """独立短事务持久化审计事件；失败时抛 HoldoutAuditWriteError（Fail-Closed）。"""
        dec = decision.strip().upper()
        if dec not in {"ALLOW", "DENY"}:
            raise HoldoutAuditWriteError(f"PHASE 2.7: 非法审计 decision={decision!r}")
        rt = require_utc(request_time, "request_time")
        sdt = require_utc(simulated_decision_time, "simulated_decision_time") if simulated_decision_time is not None else None
        role_val = actor_role.value if isinstance(actor_role, ActorRole) else str(actor_role)
        ev = HoldoutAccessEvent(
            access_event_id=f"ha_{uuid.uuid4().hex[:20]}",
            actor_identity=str(actor_identity),
            actor_role=role_val,
            request_time=rt,
            resource_identity=str(resource_identity),
            purpose=str(purpose),
            decision=dec,
            reason=str(reason),
            approval_id=approval_id,
            correlation_id=correlation_id or f"corr_{uuid.uuid4().hex[:16]}",
            simulated_decision_time=sdt,
        )
        try:
            con = self._connect()
            try:
                con.execute("BEGIN IMMEDIATE")
                con.execute(
                    """
                    INSERT INTO holdout_access_audit
                    (access_event_id, actor_identity, actor_role, request_time,
                     resource_identity, purpose, decision, reason, approval_id, correlation_id,
                     simulated_decision_time)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        ev.access_event_id,
                        ev.actor_identity,
                        ev.actor_role,
                        ev.request_time.isoformat(timespec="microseconds"),
                        ev.resource_identity,
                        ev.purpose,
                        ev.decision,
                        ev.reason,
                        ev.approval_id,
                        ev.correlation_id,
                        ev.simulated_decision_time.isoformat(timespec="microseconds") if ev.simulated_decision_time else None,
                    ],
                )
                con.commit()
            finally:
                con.close()
        except Exception as exc:
            raise HoldoutAuditWriteError(f"DSV-25: 封存访问审计写入失败，强制阻断数据暴露: {exc}") from exc
        return ev

    def list_events(self, *, actor_role: ActorRole, resource_identity: str | None = None) -> list[HoldoutAccessEvent]:
        """仅允许 SYSTEM_CORE / HUMAN_ADMIN 读取完整封存访问审计。"""
        if actor_role not in _AUDIT_READ_ALLOWED_ROLES:
            raise SecurityViolationError(
                f"PHASE 2.7: 角色 {actor_role.value} 无权读取敏感封存访问审计日志"
            )
        con = self._connect()
        try:
            if resource_identity is not None:
                rows = con.execute(
                    """
                    SELECT access_event_id, actor_identity, actor_role, request_time,
                           resource_identity, purpose, decision, reason, approval_id, correlation_id,
                           simulated_decision_time
                    FROM holdout_access_audit WHERE resource_identity = ?
                    ORDER BY request_time ASC, access_event_id ASC
                    """,
                    [resource_identity],
                ).fetchall()
            else:
                rows = con.execute(
                    """
                    SELECT access_event_id, actor_identity, actor_role, request_time,
                           resource_identity, purpose, decision, reason, approval_id, correlation_id,
                           simulated_decision_time
                    FROM holdout_access_audit ORDER BY request_time ASC, access_event_id ASC
                    """
                ).fetchall()
            return [
                HoldoutAccessEvent(
                    access_event_id=r[0],
                    actor_identity=r[1],
                    actor_role=r[2],
                    request_time=datetime.fromisoformat(r[3]).astimezone(timezone.utc),
                    resource_identity=r[4],
                    purpose=r[5],
                    decision=r[6],
                    reason=r[7],
                    approval_id=r[8],
                    correlation_id=r[9],
                    simulated_decision_time=datetime.fromisoformat(r[10]).astimezone(timezone.utc) if r[10] else None,
                )
                for r in rows
            ]
        finally:
            con.close()
