"""PHASE 2.3 增量历史指纹索引、分区状态机、三阶段批次发布与单分区并发协调。"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

from data.contracts import DataConflictError, DataContractError, compute_business_hash


def compute_market_event_key(
    *,
    exchange: str,
    market_type: str,
    symbol: str,
    data_type: str,
    timeframe: str,
    event_time: datetime,
    subtype: str = "",
) -> str:
    ev = event_time.astimezone(timezone.utc).isoformat()
    return f"{exchange}|{market_type}|{symbol}|{data_type}|{timeframe}|{ev}|{subtype}"


def compute_observation_id(
    *,
    market_event_key: str,
    availability_basis: str,
    received_time: datetime,
) -> str:
    rx = received_time.astimezone(timezone.utc).isoformat()
    raw = f"{market_event_key}|{availability_basis}|{rx}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


VALID_INDEX_STATES = {"UNINITIALIZED", "REBUILDING", "READY", "INCONSISTENT", "RECOVERY_REQUIRED"}
VALID_PUBLISH_STATES = {"PREPARING", "FILES_READY", "COMMITTED", "FAILED", "RECOVERY_REQUIRED"}


class PartitionIndexStore:
    """受控增量指纹、原始观察身份与两级原子发布清单（SQLite WAL + 可重入单分区锁）。"""

    def __init__(self, index_db_path: Path) -> None:
        self.index_db_path = Path(index_db_path)
        self.index_db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock_dir = self.index_db_path.parent / "partition_locks"
        self._lock_dir.mkdir(parents=True, exist_ok=True)
        self._thread_locks_guard = threading.Lock()
        self._thread_locks: dict[str, threading.RLock] = {}
        self._lock_depth: dict[tuple[int, str], int] = {}
        self.journal_path = self.index_db_path.parent / "commit_journal.jsonl"
        self._journal_lock = threading.Lock()
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        con = sqlite3.connect(str(self.index_db_path), timeout=30.0)
        con.execute("PRAGMA journal_mode=WAL")
        con.execute("PRAGMA synchronous=NORMAL")
        return con

    def _init_schema(self) -> None:
        con = self._connect()
        try:
            con.executescript(
                """
                CREATE TABLE IF NOT EXISTS partition_index_state (
                    partition_key TEXT PRIMARY KEY,
                    state TEXT NOT NULL,
                    indexed_batches INTEGER NOT NULL DEFAULT 0,
                    indexed_rows INTEGER NOT NULL DEFAULT 0,
                    updated_at TEXT NOT NULL,
                    last_error TEXT
                );

                CREATE TABLE IF NOT EXISTS observation_index (
                    observation_id TEXT PRIMARY KEY,
                    market_event_key TEXT NOT NULL,
                    availability_basis TEXT NOT NULL,
                    received_time TEXT NOT NULL,
                    data_version_num INTEGER NOT NULL,
                    content_hash TEXT NOT NULL,
                    batch_id TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_obs_event_basis
                    ON observation_index(market_event_key, availability_basis, received_time);

                CREATE TABLE IF NOT EXISTS revision_index (
                    market_event_key TEXT NOT NULL,
                    availability_basis TEXT NOT NULL,
                    data_version_num INTEGER NOT NULL,
                    content_hash TEXT NOT NULL,
                    biz_sig_json TEXT NOT NULL,
                    first_rx TEXT NOT NULL,
                    last_rx TEXT,
                    PRIMARY KEY (market_event_key, availability_basis, data_version_num)
                );
                CREATE INDEX IF NOT EXISTS idx_rev_event
                    ON revision_index(market_event_key);

                CREATE TABLE IF NOT EXISTS logical_batches (
                    batch_id TEXT PRIMARY KEY,
                    logical_key TEXT NOT NULL,
                    partition_key TEXT NOT NULL,
                    status TEXT NOT NULL,
                    expected_files INTEGER NOT NULL,
                    committed_files INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_lb_partition_status
                    ON logical_batches(partition_key, status);

                CREATE TABLE IF NOT EXISTS batch_files (
                    file_id TEXT PRIMARY KEY,
                    batch_id TEXT NOT NULL,
                    partition_key TEXT NOT NULL,
                    month_key TEXT NOT NULL,
                    parquet_path TEXT NOT NULL,
                    row_count INTEGER NOT NULL,
                    file_sha256 TEXT NOT NULL,
                    status TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_bf_partition_status
                    ON batch_files(partition_key, status);

                CREATE TABLE IF NOT EXISTS batch_manifest (
                    batch_id TEXT PRIMARY KEY,
                    partition_key TEXT NOT NULL,
                    parquet_path TEXT NOT NULL,
                    row_count INTEGER NOT NULL,
                    file_sha256 TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_batch_partition
                    ON batch_manifest(partition_key, status);

                CREATE TABLE IF NOT EXISTS journal_outbox (
                    outbox_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_type TEXT NOT NULL,
                    partition_key TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    sha256 TEXT NOT NULL,
                    exported INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_outbox_exported
                    ON journal_outbox(exported, outbox_id);

                CREATE TABLE IF NOT EXISTS funding_schedule_proofs (
                    interval_evidence_id TEXT PRIMARY KEY,
                    exchange TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    interval_hours INTEGER NOT NULL,
                    source TEXT NOT NULL,
                    evidence_type TEXT NOT NULL,
                    effective_from TEXT NOT NULL,
                    effective_to TEXT,
                    verified_at TEXT NOT NULL,
                    schedule_version_id TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_fsp_instrument
                    ON funding_schedule_proofs(exchange, symbol, schedule_version_id);

                CREATE TABLE IF NOT EXISTS funding_event_proof_links (
                    market_event_key TEXT NOT NULL,
                    interval_evidence_id TEXT NOT NULL,
                    linked_at TEXT NOT NULL,
                    PRIMARY KEY (market_event_key, interval_evidence_id)
                );
                """
            )
            cols = {r[1] for r in con.execute("PRAGMA table_info(revision_index)").fetchall()}
            if "last_rx" not in cols:
                con.execute("ALTER TABLE revision_index ADD COLUMN last_rx TEXT")
                # R3-P0-02: 从已有 observation_index 聚合恢复每个修订的真实 MIN/MAX received_time
                con.execute(
                    """
                    UPDATE revision_index
                    SET first_rx = COALESCE(
                        (SELECT MIN(o.received_time) FROM observation_index o
                         WHERE o.market_event_key = revision_index.market_event_key
                           AND o.availability_basis = revision_index.availability_basis
                           AND o.data_version_num = revision_index.data_version_num),
                        first_rx
                    ),
                    last_rx = COALESCE(
                        (SELECT MAX(o.received_time) FROM observation_index o
                         WHERE o.market_event_key = revision_index.market_event_key
                           AND o.availability_basis = revision_index.availability_basis
                           AND o.data_version_num = revision_index.data_version_num),
                        first_rx
                    )
                    WHERE last_rx IS NULL
                    """
                )
            con.commit()
        finally:
            con.close()

    @contextmanager
    def partition_lock(self, partition_key: str) -> Iterator[None]:
        """单分区并发写入互斥锁（可重入线程锁 + 最外层跨进程 fcntl.flock）。"""
        safe_name = hashlib.sha256(partition_key.encode("utf-8")).hexdigest()[:16]
        with self._thread_locks_guard:
            tlock = self._thread_locks.setdefault(safe_name, threading.RLock())

        lock_file = self._lock_dir / f"{safe_name}.lock"
        tid = threading.get_ident()
        depth_key = (tid, safe_name)
        with tlock:
            cur_depth = self._lock_depth.get(depth_key, 0)
            self._lock_depth[depth_key] = cur_depth + 1
            if cur_depth == 0:
                with open(lock_file, "a+", encoding="utf-8") as fh:
                    fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
                    try:
                        yield
                    finally:
                        fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
                        self._lock_depth.pop(depth_key, None)
            else:
                try:
                    yield
                finally:
                    self._lock_depth[depth_key] = cur_depth

    def get_partition_state(self, partition_key: str) -> str:
        con = self._connect()
        try:
            row = con.execute(
                "SELECT state FROM partition_index_state WHERE partition_key = ?",
                [partition_key],
            ).fetchone()
            return str(row[0]) if row else "UNINITIALIZED"
        finally:
            con.close()

    def get_partition_last_error(self, partition_key: str) -> str | None:
        con = self._connect()
        try:
            row = con.execute(
                "SELECT last_error FROM partition_index_state WHERE partition_key = ?",
                [partition_key],
            ).fetchone()
            return str(row[0]) if row and row[0] is not None else None
        finally:
            con.close()

    def set_partition_state(
        self,
        partition_key: str,
        state: str,
        *,
        indexed_batches: int | None = None,
        indexed_rows: int | None = None,
        last_error: str | None = None,
    ) -> None:
        if state not in VALID_INDEX_STATES:
            raise ValueError(f"非法的索引状态: {state!r}")
        now_iso = datetime.now(timezone.utc).isoformat()
        con = self._connect()
        try:
            con.execute("BEGIN IMMEDIATE")
            cur = con.execute(
                "SELECT indexed_batches, indexed_rows FROM partition_index_state WHERE partition_key = ?",
                [partition_key],
            ).fetchone()
            b_cnt = indexed_batches if indexed_batches is not None else (int(cur[0]) if cur else 0)
            r_cnt = indexed_rows if indexed_rows is not None else (int(cur[1]) if cur else 0)
            con.execute(
                """
                INSERT OR REPLACE INTO partition_index_state
                (partition_key, state, indexed_batches, indexed_rows, updated_at, last_error)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                [partition_key, state, b_cnt, r_cnt, now_iso, last_error],
            )
            con.commit()
        except Exception:
            con.rollback()
            raise
        finally:
            con.close()

    def record_funding_schedule_proof(
        self,
        *,
        interval_evidence_id: str,
        exchange: str,
        symbol: str,
        interval_hours: int,
        source: str,
        evidence_type: str,
        effective_from: datetime,
        effective_to: datetime | None,
        verified_at: datetime,
        schedule_version_id: str,
    ) -> None:
        """R3-P0-01 / FINAL-P0-02-A: 持久化不可变 Funding 周期证明（强制 UTC 与规范化 ID 重算校验）。"""
        for fname, dt_val in (("effective_from", effective_from), ("verified_at", verified_at)):
            if not isinstance(dt_val, datetime) or dt_val.tzinfo is None or dt_val.utcoffset() is None:
                raise DataContractError(f"FINAL-P0-02: {fname} 必须为带时区 UTC datetime（拒绝 naive）")
        if effective_to is not None and (
            not isinstance(effective_to, datetime) or effective_to.tzinfo is None or effective_to.utcoffset() is None
        ):
            raise DataContractError("FINAL-P0-02: effective_to 必须为带时区 UTC datetime（拒绝 naive）")

        ex_norm = exchange.strip().lower()
        sym_norm = symbol.strip().upper()
        src_norm = source.strip()
        et_norm = evidence_type.strip().upper()
        sv_norm = schedule_version_id.strip()
        ef_utc = effective_from.astimezone(timezone.utc)
        et_utc = effective_to.astimezone(timezone.utc) if effective_to is not None else None
        va_utc = verified_at.astimezone(timezone.utc)

        # 使用与 FundingIntervalEvidence.interval_evidence_id 完全相同的规范化 SHA-256 公式重算
        raw_id = "|".join(
            [
                ex_norm,
                sym_norm,
                "CONFIRMED" if et_norm == "EXCHANGE_OFFICIAL_SCHEDULE" else "ESTIMATED",
                str(int(interval_hours)),
                et_norm,
                src_norm,
                ef_utc.isoformat(),
                et_utc.isoformat() if et_utc is not None else "",
                va_utc.isoformat(),
                sv_norm,
            ]
        )
        expected_id = hashlib.sha256(raw_id.encode("utf-8")).hexdigest()[:24]
        if interval_evidence_id != expected_id:
            raise DataContractError(
                f"FINAL-P0-02: Funding 证明 ID 不匹配：传入={interval_evidence_id!r} != 规范化重算={expected_id!r}"
            )

        now_iso = datetime.now(timezone.utc).isoformat()
        ef_iso = ef_utc.isoformat()
        et_iso = et_utc.isoformat() if et_utc is not None else None
        va_iso = va_utc.isoformat()
        con = self._connect()
        try:
            existing = con.execute(
                """
                SELECT exchange, symbol, interval_hours, source, evidence_type,
                       effective_from, effective_to, verified_at, schedule_version_id
                FROM funding_schedule_proofs WHERE interval_evidence_id = ?
                """,
                [expected_id],
            ).fetchone()
            new_tuple = (
                ex_norm,
                sym_norm,
                int(interval_hours),
                src_norm,
                et_norm,
                ef_iso,
                et_iso,
                va_iso,
                sv_norm,
            )
            if existing is not None:
                if tuple(existing) != new_tuple:
                    raise DataConflictError(
                        f"R3-P0-01: Funding 证明 ID {expected_id!r} 已存在但内容冲突"
                    )
                return
            con.execute(
                """
                INSERT INTO funding_schedule_proofs
                (interval_evidence_id, exchange, symbol, interval_hours, source, evidence_type,
                 effective_from, effective_to, verified_at, schedule_version_id, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [expected_id, *new_tuple, now_iso],
            )
            con.commit()
        finally:
            con.close()

    def link_funding_event_proof(self, *, market_event_key: str, interval_evidence_id: str) -> None:
        """FINAL-P0-02-D: 记录经济事件与权威周期证明的不可变关联血缘（支持证明 A->B 升级审计）。"""
        now_iso = datetime.now(timezone.utc).isoformat()
        con = self._connect()
        try:
            con.execute(
                """
                INSERT OR IGNORE INTO funding_event_proof_links
                (market_event_key, interval_evidence_id, linked_at)
                VALUES (?, ?, ?)
                """,
                [market_event_key, interval_evidence_id, now_iso],
            )
            con.commit()
        finally:
            con.close()

    def list_funding_event_proofs(self, market_event_key: str) -> list[dict[str, Any]]:
        con = self._connect()
        try:
            rows = con.execute(
                """
                SELECT market_event_key, interval_evidence_id, linked_at
                FROM funding_event_proof_links
                WHERE market_event_key = ?
                ORDER BY linked_at ASC, interval_evidence_id ASC
                """,
                [market_event_key],
            ).fetchall()
            return [
                {
                    "market_event_key": r[0],
                    "interval_evidence_id": r[1],
                    "linked_at": datetime.fromisoformat(r[2]).astimezone(timezone.utc),
                }
                for r in rows
            ]
        finally:
            con.close()

    def get_funding_schedule_proof(self, interval_evidence_id: str) -> dict[str, Any] | None:
        con = self._connect()
        try:
            r = con.execute(
                """
                SELECT interval_evidence_id, exchange, symbol, interval_hours, source,
                       evidence_type, effective_from, effective_to, verified_at,
                       schedule_version_id, created_at
                FROM funding_schedule_proofs WHERE interval_evidence_id = ?
                """,
                [interval_evidence_id],
            ).fetchone()
            if r is None:
                return None
            return {
                "interval_evidence_id": r[0],
                "exchange": r[1],
                "symbol": r[2],
                "interval_hours": int(r[3]),
                "source": r[4],
                "evidence_type": r[5],
                "effective_from": datetime.fromisoformat(r[6]).astimezone(timezone.utc),
                "effective_to": datetime.fromisoformat(r[7]).astimezone(timezone.utc) if r[7] else None,
                "verified_at": datetime.fromisoformat(r[8]).astimezone(timezone.utc),
                "schedule_version_id": r[9],
                "created_at": datetime.fromisoformat(r[10]).astimezone(timezone.utc),
            }
        finally:
            con.close()

    def list_funding_schedule_proofs(
        self,
        *,
        exchange: str | None = None,
        symbol: str | None = None,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if exchange is not None:
            clauses.append("exchange = ?")
            params.append(exchange.strip().lower())
        if symbol is not None:
            clauses.append("symbol = ?")
            params.append(symbol.strip().upper())
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        con = self._connect()
        try:
            rows = con.execute(
                f"""
                SELECT interval_evidence_id, exchange, symbol, interval_hours, source,
                       evidence_type, effective_from, effective_to, verified_at,
                       schedule_version_id, created_at
                FROM funding_schedule_proofs {where}
                ORDER BY verified_at ASC, interval_evidence_id ASC
                """,
                params,
            ).fetchall()
            return [
                {
                    "interval_evidence_id": r[0],
                    "exchange": r[1],
                    "symbol": r[2],
                    "interval_hours": int(r[3]),
                    "source": r[4],
                    "evidence_type": r[5],
                    "effective_from": datetime.fromisoformat(r[6]).astimezone(timezone.utc),
                    "effective_to": datetime.fromisoformat(r[7]).astimezone(timezone.utc) if r[7] else None,
                    "verified_at": datetime.fromisoformat(r[8]).astimezone(timezone.utc),
                    "schedule_version_id": r[9],
                    "created_at": datetime.fromisoformat(r[10]).astimezone(timezone.utc),
                }
                for r in rows
            ]
        finally:
            con.close()

    def reset_partition_state_for_test(self, partition_key: str) -> None:
        """测试专用：模拟索引丢失/重置以验证受控重建保护。"""
        con = self._connect()
        try:
            con.execute("BEGIN IMMEDIATE")
            con.execute("DELETE FROM partition_index_state WHERE partition_key = ?", [partition_key])
            con.execute(
                "DELETE FROM observation_index WHERE market_event_key LIKE ?",
                [f"{partition_key.replace('/', '|')}|%"],
            )
            con.execute(
                "DELETE FROM revision_index WHERE market_event_key LIKE ?",
                [f"{partition_key.replace('/', '|')}|%"],
            )
            con.execute("DELETE FROM logical_batches WHERE partition_key = ?", [partition_key])
            con.execute("DELETE FROM batch_files WHERE partition_key = ?", [partition_key])
            con.execute("DELETE FROM batch_manifest WHERE partition_key = ?", [partition_key])
            con.commit()
        finally:
            con.close()

    def ensure_partition_ready_or_fail(self, partition_key: str, *, base_dir: Path) -> None:
        """P0-01: 检查分区索引状态；旧文件存在但索引未就绪时拒绝直接写入。"""
        state = self.get_partition_state(partition_key)
        if state == "READY":
            return
        if state in {"REBUILDING", "INCONSISTENT", "RECOVERY_REQUIRED"}:
            raise DataContractError(
                f"分区 {partition_key} 索引处于 {state} 状态，禁止不受控正式写入，请先执行受控重建或恢复"
            )
        # UNINITIALIZED
        has_existing_parquet = base_dir.exists() and any(base_dir.glob("*/part_*.parquet"))
        if has_existing_parquet:
            raise DataContractError(
                f"分区 {partition_key} 存在未初始化索引的历史 Parquet 文件 (UNINITIALIZED)，禁止直接写入，请先调用 rebuild_partition_index"
            )
        self.set_partition_state(partition_key, "READY", indexed_batches=0, indexed_rows=0)

    def begin_logical_batch(
        self,
        *,
        batch_id: str,
        logical_key: str,
        partition_key: str,
        expected_files: int,
    ) -> None:
        now_iso = datetime.now(timezone.utc).isoformat()
        con = self._connect()
        try:
            con.execute("BEGIN IMMEDIATE")
            existing = con.execute(
                "SELECT logical_key, status FROM logical_batches WHERE batch_id = ?",
                [batch_id],
            ).fetchone()
            if existing is not None:
                if existing[1] == "COMMITTED" and existing[0] != logical_key:
                    raise DataConflictError(
                        f"已提交逻辑批次 {batch_id} 不可被不同内容静默替换"
                    )
            con.execute(
                """
                INSERT OR REPLACE INTO logical_batches
                (batch_id, logical_key, partition_key, status, expected_files, committed_files, created_at, updated_at)
                VALUES (?, ?, ?, 'PREPARING', ?, 0, ?, ?)
                """,
                [batch_id, logical_key, partition_key, expected_files, now_iso, now_iso],
            )
            con.commit()
        except Exception:
            con.rollback()
            raise
        finally:
            con.close()

    def mark_batch_files_ready(
        self,
        *,
        batch_id: str,
        partition_key: str,
        files_meta: list[dict[str, Any]],
    ) -> None:
        now_iso = datetime.now(timezone.utc).isoformat()
        con = self._connect()
        try:
            con.execute("BEGIN IMMEDIATE")
            for fm in files_meta:
                file_id = hashlib.sha256(f"{batch_id}|{fm['month_key']}|{fm['parquet_path']}".encode("utf-8")).hexdigest()[:24]
                con.execute(
                    """
                    INSERT OR REPLACE INTO batch_files
                    (file_id, batch_id, partition_key, month_key, parquet_path, row_count, file_sha256, status)
                    VALUES (?, ?, ?, ?, ?, ?, ?, 'FILES_READY')
                    """,
                    [
                        file_id,
                        batch_id,
                        partition_key,
                        fm["month_key"],
                        str(fm["parquet_path"]),
                        int(fm["row_count"]),
                        fm["file_sha256"],
                    ],
                )
            con.execute(
                "UPDATE logical_batches SET status = 'FILES_READY', updated_at = ? WHERE batch_id = ?",
                [now_iso, batch_id],
            )
            con.commit()
        except Exception:
            con.rollback()
            raise
        finally:
            con.close()

    def mark_logical_batch_failed(self, batch_id: str) -> None:
        now_iso = datetime.now(timezone.utc).isoformat()
        con = self._connect()
        try:
            con.execute(
                "UPDATE logical_batches SET status = 'FAILED', updated_at = ? WHERE batch_id = ? AND status != 'COMMITTED'",
                [now_iso, batch_id],
            )
            con.commit()
        finally:
            con.close()

    def _append_journal(self, event_type: str, payload: dict[str, Any], *, event_id: str | None = None) -> None:
        canonical_payload = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
        stable_eid = event_id or hashlib.sha256(
            f"{event_type}|{canonical_payload}".encode("utf-8")
        ).hexdigest()
        record = {
            "event_id": stable_eid,
            "event_type": event_type,
            "ts": datetime.now(timezone.utc).isoformat(),
            "payload": payload,
        }
        raw_body = json.dumps(record, sort_keys=True, separators=(",", ":"), default=str)
        digest = hashlib.sha256(raw_body.encode("utf-8")).hexdigest()
        line = json.dumps({"body": record, "sha256": digest}, separators=(",", ":"))
        lock_file = self._lock_dir / "_journal.lock"
        with self._journal_lock:
            with open(lock_file, "a+", encoding="utf-8") as lfh:
                fcntl.flock(lfh.fileno(), fcntl.LOCK_EX)
                try:
                    with open(self.journal_path, "a", encoding="utf-8") as fh:
                        fh.write(line + "\n")
                        fh.flush()
                        os.fsync(fh.fileno())
                finally:
                    fcntl.flock(lfh.fileno(), fcntl.LOCK_UN)

    def _enqueue_outbox(self, con: sqlite3.Connection, event_type: str, partition_key: str, payload: dict[str, Any]) -> None:
        now_iso = datetime.now(timezone.utc).isoformat()
        canonical_payload = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
        stable_eid = hashlib.sha256(
            f"{event_type}|{partition_key}|{canonical_payload}".encode("utf-8")
        ).hexdigest()
        record = {"event_id": stable_eid, "event_type": event_type, "ts": now_iso, "payload": payload}
        raw_body = json.dumps(record, sort_keys=True, separators=(",", ":"), default=str)
        digest = hashlib.sha256(raw_body.encode("utf-8")).hexdigest()
        con.execute(
            """
            INSERT INTO journal_outbox (event_type, partition_key, payload_json, sha256, exported, created_at)
            VALUES (?, ?, ?, ?, 0, ?)
            """,
            [event_type, partition_key, raw_body, digest, now_iso],
        )

    def flush_journal_outbox(self) -> int:
        """幂等（at-least-once + 稳定 event_id）导出 SQLite 同事务持久化的待导出恢复事件至 commit_journal.jsonl。"""
        exported = 0
        con = self._connect()
        try:
            rows = con.execute(
                "SELECT outbox_id, event_type, payload_json FROM journal_outbox WHERE exported = 0 ORDER BY outbox_id ASC"
            ).fetchall()
        finally:
            con.close()
        for oid, etype, pjson in rows:
            body = json.loads(pjson)
            self._append_journal(etype, body["payload"], event_id=body.get("event_id"))
            con2 = self._connect()
            try:
                con2.execute("UPDATE journal_outbox SET exported = 1 WHERE outbox_id = ?", [oid])
                con2.commit()
            finally:
                con2.close()
            exported += 1
        return exported

    def has_committed_batches(self, partition_key: str) -> bool:
        con = self._connect()
        try:
            row = con.execute(
                "SELECT 1 FROM logical_batches WHERE partition_key = ? AND status = 'COMMITTED' LIMIT 1",
                [partition_key],
            ).fetchone()
            return row is not None
        finally:
            con.close()

    def read_commit_journal(self, partition_key: str) -> list[dict[str, Any]]:
        if not self.journal_path.exists():
            return []
        out: list[dict[str, Any]] = []
        with open(self.journal_path, "r", encoding="utf-8") as fh:
            for idx, raw_line in enumerate(fh, start=1):
                s = raw_line.strip()
                if not s:
                    continue
                try:
                    wrapper = json.loads(s)
                    body = wrapper["body"]
                    expected = wrapper["sha256"]
                    actual = hashlib.sha256(
                        json.dumps(body, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
                    ).hexdigest()
                    if actual != expected:
                        raise DataContractError(f"commit_journal 第 {idx} 行 SHA-256 校验失败")
                except DataContractError:
                    raise
                except Exception as exc:
                    raise DataContractError(f"commit_journal 第 {idx} 行格式损坏: {exc}") from exc
                if body.get("payload", {}).get("partition_key") == partition_key:
                    out.append(body)
        return out

    def commit_logical_batch(
        self,
        *,
        batch_id: str,
        logical_key: str = "",
        partition_key: str,
        files_meta: list[dict[str, Any]],
        entries: list[dict[str, Any]],
        extra_observation_entries: list[dict[str, Any]] | None = None,
        proof_links: list[tuple[str, str]] | None = None,
        write_journal: bool = True,
    ) -> None:
        """原子提交观察索引、修订索引、证明关联、batch_files、batch_manifest 与 logical_batches(COMMITTED)。"""
        now_iso = datetime.now(timezone.utc).isoformat()
        con = self._connect()
        try:
            con.execute("BEGIN IMMEDIATE")
            for ent in entries:
                oid = ent["observation_id"]
                me_key = ent["market_event_key"]
                basis = ent["availability_basis"]
                rx_iso = ent["received_time"].astimezone(timezone.utc).isoformat()
                vnum = int(ent["data_version_num"])
                chash = ent["content_hash"]
                obs_hash = ent.get("biz_hash", chash)
                sig_json = json.dumps(ent["biz_sig"], separators=(",", ":"))

                row_obs = con.execute(
                    "SELECT content_hash FROM observation_index WHERE observation_id = ?",
                    [oid],
                ).fetchone()
                if row_obs is not None:
                    if row_obs[0] != obs_hash:
                        raise DataConflictError(
                            f"并发原始观察冲突: observation_id={oid[:12]} 内容不一致"
                        )
                else:
                    con.execute(
                        """
                        INSERT INTO observation_index
                        (observation_id, market_event_key, availability_basis, received_time, data_version_num, content_hash, batch_id)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        [oid, me_key, basis, rx_iso, vnum, obs_hash, batch_id],
                    )

                row_rev = con.execute(
                    """
                    SELECT content_hash, first_rx, COALESCE(last_rx, first_rx) FROM revision_index
                    WHERE market_event_key = ? AND availability_basis = ? AND data_version_num = ?
                    """,
                    [me_key, basis, vnum],
                ).fetchone()
                if row_rev is None:
                    con.execute(
                        """
                        INSERT INTO revision_index
                        (market_event_key, availability_basis, data_version_num, content_hash, biz_sig_json, first_rx, last_rx)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        [me_key, basis, vnum, chash, sig_json, rx_iso, rx_iso],
                    )
                else:
                    if row_rev[0] != chash:
                        raise DataConflictError(
                            f"修订索引版本冲突: ({me_key}, {basis}, v{vnum})"
                        )
                    old_first = datetime.fromisoformat(row_rev[1]).astimezone(timezone.utc)
                    old_last = datetime.fromisoformat(row_rev[2]).astimezone(timezone.utc)
                    new_rx = ent["received_time"].astimezone(timezone.utc)
                    con.execute(
                        """
                        UPDATE revision_index SET first_rx = ?, last_rx = ?
                        WHERE market_event_key = ? AND availability_basis = ? AND data_version_num = ?
                        """,
                        [min(old_first, new_rx).isoformat(), max(old_last, new_rx).isoformat(), me_key, basis, vnum],
                    )

            for ent in extra_observation_entries or []:
                oid = ent["observation_id"]
                me_key = ent["market_event_key"]
                basis = ent["availability_basis"]
                rx_dt = ent["received_time"].astimezone(timezone.utc)
                rx_iso = rx_dt.isoformat()
                vnum = int(ent["data_version_num"])
                obs_hash = ent["biz_hash"]

                row_rev = con.execute(
                    "SELECT first_rx, COALESCE(last_rx, first_rx) FROM revision_index WHERE market_event_key = ? AND availability_basis = ? AND data_version_num = ?",
                    [me_key, basis, vnum],
                ).fetchone()
                if row_rev is None:
                    raise DataConflictError(f"观察证据指向不存在的正式修订: ({me_key}, {basis}, v{vnum})")
                row_obs = con.execute(
                    "SELECT content_hash FROM observation_index WHERE observation_id = ?",
                    [oid],
                ).fetchone()
                if row_obs is not None:
                    if row_obs[0] != obs_hash:
                        raise DataConflictError(f"TD-P2-04 原始观察身份冲突: observation_id={oid[:12]}")
                else:
                    con.execute(
                        """
                        INSERT INTO observation_index
                        (observation_id, market_event_key, availability_basis, received_time, data_version_num, content_hash, batch_id)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        [oid, me_key, basis, rx_iso, vnum, obs_hash, batch_id],
                    )
                old_first = datetime.fromisoformat(row_rev[0]).astimezone(timezone.utc)
                old_last = datetime.fromisoformat(row_rev[1]).astimezone(timezone.utc)
                con.execute(
                    "UPDATE revision_index SET first_rx = ?, last_rx = ? WHERE market_event_key = ? AND availability_basis = ? AND data_version_num = ?",
                    [min(old_first, rx_dt).isoformat(), max(old_last, rx_dt).isoformat(), me_key, basis, vnum],
                )

            total_rows = 0
            for idx, fm in enumerate(files_meta):
                sub_bid = batch_id if len(files_meta) == 1 else f"{batch_id}_{idx}"
                total_rows += int(fm["row_count"])
                con.execute(
                    """
                    INSERT OR REPLACE INTO batch_manifest
                    (batch_id, partition_key, parquet_path, row_count, file_sha256, status, created_at)
                    VALUES (?, ?, ?, ?, ?, 'COMMITTED', ?)
                    """,
                    [sub_bid, partition_key, str(fm["parquet_path"]), int(fm["row_count"]), fm["file_sha256"], now_iso],
                )
            con.execute(
                "UPDATE batch_files SET status = 'COMMITTED' WHERE batch_id = ?",
                [batch_id],
            )
            con.execute(
                """
                UPDATE logical_batches
                SET status = 'COMMITTED', committed_files = ?, updated_at = ?
                WHERE batch_id = ?
                """,
                [len(files_meta), now_iso, batch_id],
            )
            con.execute(
                """
                UPDATE partition_index_state
                SET indexed_batches = indexed_batches + 1,
                    indexed_rows = indexed_rows + ?,
                    updated_at = ?,
                    last_error = NULL
                WHERE partition_key = ?
                """,
                [total_rows, now_iso, partition_key],
            )
            journal_payload = None
            if write_journal:
                journal_payload = {
                    "batch_id": batch_id,
                    "logical_key": logical_key,
                    "partition_key": partition_key,
                    "files_meta": [
                        {
                            "month_key": fm["month_key"],
                            "parquet_path": str(fm["parquet_path"]),
                            "row_count": int(fm["row_count"]),
                            "file_sha256": fm["file_sha256"],
                        }
                        for fm in files_meta
                    ],
                    "entries": [
                        {
                            "observation_id": e["observation_id"],
                            "market_event_key": e["market_event_key"],
                            "availability_basis": e["availability_basis"],
                            "received_time": e["received_time"].astimezone(timezone.utc).isoformat(),
                            "data_version_num": int(e["data_version_num"]),
                            "content_hash": e["content_hash"],
                            "biz_hash": e.get("biz_hash", e["content_hash"]),
                            "biz_sig": e["biz_sig"],
                        }
                        for e in entries
                    ],
                    "extra_observation_entries": [
                        {
                            "observation_id": e["observation_id"],
                            "market_event_key": e["market_event_key"],
                            "availability_basis": e["availability_basis"],
                            "received_time": e["received_time"].astimezone(timezone.utc).isoformat(),
                            "data_version_num": int(e["data_version_num"]),
                            "biz_hash": e["biz_hash"],
                        }
                        for e in (extra_observation_entries or [])
                    ],
                }
                self._enqueue_outbox(con, "BATCH_COMMITTED", partition_key, journal_payload)
            # FINAL-P0-02: 证明关联与正式批次、观察索引、修订索引同一 SQLite 事务原子提交
            for ev_mk, ev_id in proof_links or []:
                con.execute(
                    """
                    INSERT OR IGNORE INTO funding_event_proof_links
                    (market_event_key, interval_evidence_id, linked_at)
                    VALUES (?, ?, ?)
                    """,
                    [ev_mk, ev_id, now_iso],
                )
            con.commit()
        except Exception:
            con.rollback()
            raise
        finally:
            con.close()

        if write_journal and journal_payload is not None:
            self.flush_journal_outbox()

    def record_observation_evidence(
        self,
        *,
        partition_key: str = "",
        entries: list[dict[str, Any]],
        proof_links: list[tuple[str, str]] | None = None,
        write_journal: bool = True,
    ) -> None:
        """P0-03 / R2-P0-02 / FINAL-P0-02: 在同一事务内确认目标正式修订存在后再持久化观察证据与证明关联。"""
        if not entries and not proof_links:
            return
        now_iso = datetime.now(timezone.utc).isoformat()
        con = self._connect()
        try:
            con.execute("BEGIN IMMEDIATE")
            for ent in entries:
                oid = ent["observation_id"]
                me_key = ent["market_event_key"]
                basis = ent["availability_basis"]
                rx_dt = ent["received_time"].astimezone(timezone.utc)
                rx_iso = rx_dt.isoformat()
                vnum = int(ent["data_version_num"])
                obs_hash = ent["biz_hash"]
                batch_id = ent.get("batch_id", "obs_only")

                row_rev = con.execute(
                    "SELECT first_rx, COALESCE(last_rx, first_rx) FROM revision_index WHERE market_event_key = ? AND availability_basis = ? AND data_version_num = ?",
                    [me_key, basis, vnum],
                ).fetchone()
                if row_rev is None:
                    raise DataConflictError(f"观察证据指向不存在的正式修订: ({me_key}, {basis}, v{vnum})")

                row_obs = con.execute(
                    "SELECT content_hash FROM observation_index WHERE observation_id = ?",
                    [oid],
                ).fetchone()
                if row_obs is not None:
                    if row_obs[0] != obs_hash:
                        raise DataConflictError(
                            f"TD-P2-04 原始观察身份冲突：observation_id={oid[:12]} ({me_key}, {basis}, {rx_iso}) 已存在不同业务内容"
                        )
                else:
                    con.execute(
                        """
                        INSERT INTO observation_index
                        (observation_id, market_event_key, availability_basis, received_time, data_version_num, content_hash, batch_id)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        [oid, me_key, basis, rx_iso, vnum, obs_hash, batch_id],
                    )
                old_first = datetime.fromisoformat(row_rev[0]).astimezone(timezone.utc)
                old_last = datetime.fromisoformat(row_rev[1]).astimezone(timezone.utc)
                con.execute(
                    "UPDATE revision_index SET first_rx = ?, last_rx = ? WHERE market_event_key = ? AND availability_basis = ? AND data_version_num = ?",
                    [min(old_first, rx_dt).isoformat(), max(old_last, rx_dt).isoformat(), me_key, basis, vnum],
                )
            obs_journal_payload = None
            if write_journal and partition_key and entries:
                obs_journal_payload = {
                    "partition_key": partition_key,
                    "entries": [
                        {
                            "observation_id": e["observation_id"],
                            "market_event_key": e["market_event_key"],
                            "availability_basis": e["availability_basis"],
                            "received_time": e["received_time"].astimezone(timezone.utc).isoformat(),
                            "data_version_num": int(e["data_version_num"]),
                            "biz_hash": e["biz_hash"],
                        }
                        for e in entries
                    ],
                }
                self._enqueue_outbox(con, "OBS_EVIDENCE", partition_key, obs_journal_payload)
            # FINAL-P0-02: 仅观察/证明升级路径下确认正式业务事件存在，并与观察证据同事务原子提交证明关联
            for ev_mk, ev_id in proof_links or []:
                rev_exists = con.execute(
                    "SELECT 1 FROM revision_index WHERE market_event_key = ? LIMIT 1",
                    [ev_mk],
                ).fetchone()
                if rev_exists is None:
                    raise DataConflictError(f"FINAL-P0-02: 证明关联指向不存在的正式业务事件: {ev_mk}")
                con.execute(
                    """
                    INSERT OR IGNORE INTO funding_event_proof_links
                    (market_event_key, interval_evidence_id, linked_at)
                    VALUES (?, ?, ?)
                    """,
                    [ev_mk, ev_id, now_iso],
                )
            con.commit()
        except Exception:
            con.rollback()
            raise
        finally:
            con.close()

        if write_journal and partition_key and obs_journal_payload is not None:
            self.flush_journal_outbox()

    def get_observation(self, observation_id: str) -> dict[str, Any] | None:
        con = self._connect()
        try:
            row = con.execute(
                """
                SELECT observation_id, market_event_key, availability_basis, received_time,
                       data_version_num, content_hash, batch_id
                FROM observation_index WHERE observation_id = ?
                """,
                [observation_id],
            ).fetchone()
            if not row:
                return None
            return {
                "observation_id": row[0],
                "market_event_key": row[1],
                "availability_basis": row[2],
                "received_time": datetime.fromisoformat(row[3]),
                "data_version_num": int(row[4]),
                "content_hash": row[5],
                "batch_id": row[6],
            }
        finally:
            con.close()

    def load_versions_for_events(
        self, market_event_keys: list[str]
    ) -> dict[str, list[tuple[int, tuple[Any, ...], str, datetime, datetime]]]:
        if not market_event_keys:
            return {}
        unique_keys = list(dict.fromkeys(market_event_keys))
        out: dict[str, list[tuple[int, tuple[Any, ...], str, datetime, datetime]]] = {}
        con = self._connect()
        try:
            for i in range(0, len(unique_keys), 500):
                chunk = unique_keys[i : i + 500]
                placeholders = ",".join("?" for _ in chunk)
                rows = con.execute(
                    f"""
                    SELECT market_event_key, data_version_num, biz_sig_json, availability_basis, first_rx, COALESCE(last_rx, first_rx)
                    FROM revision_index
                    WHERE market_event_key IN ({placeholders})
                    ORDER BY data_version_num ASC
                    """,
                    chunk,
                ).fetchall()
                for r in rows:
                    sig = tuple(json.loads(r[2]))
                    rx_first = datetime.fromisoformat(r[4]).astimezone(timezone.utc)
                    rx_last = datetime.fromisoformat(r[5]).astimezone(timezone.utc)
                    out.setdefault(r[0], []).append((int(r[1]), sig, str(r[3]), rx_first, rx_last))
            return out
        finally:
            con.close()

    def load_fingerprints_for_events(
        self, market_event_keys: list[str]
    ) -> dict[tuple[str, int], tuple[str, datetime]]:
        if not market_event_keys:
            return {}
        unique_keys = list(dict.fromkeys(market_event_keys))
        out: dict[tuple[str, int], tuple[str, datetime]] = {}
        con = self._connect()
        try:
            for i in range(0, len(unique_keys), 500):
                chunk = unique_keys[i : i + 500]
                placeholders = ",".join("?" for _ in chunk)
                rows = con.execute(
                    f"""
                    SELECT market_event_key, data_version_num, content_hash, first_rx
                    FROM revision_index
                    WHERE market_event_key IN ({placeholders})
                    """,
                    chunk,
                ).fetchall()
                for r in rows:
                    out[(r[0], int(r[1]))] = (
                        str(r[2]),
                        datetime.fromisoformat(r[3]).astimezone(timezone.utc),
                    )
            return out
        finally:
            con.close()

    def validate_observations_no_conflict(
        self,
        items: list[tuple[str, str, str, datetime, str]],
    ) -> set[str]:
        if not items:
            return set()
        obs_ids = list({it[0] for it in items})
        existing_obs: dict[str, str] = {}
        con = self._connect()
        try:
            for i in range(0, len(obs_ids), 500):
                chunk = obs_ids[i : i + 500]
                placeholders = ",".join("?" for _ in chunk)
                rows = con.execute(
                    f"SELECT observation_id, content_hash FROM observation_index WHERE observation_id IN ({placeholders})",
                    chunk,
                ).fetchall()
                for r in rows:
                    existing_obs[r[0]] = r[1]
        finally:
            con.close()

        idempotent_ids: set[str] = set()
        for oid, me_key, basis, rx_dt, chash in items:
            if oid in existing_obs:
                if existing_obs[oid] != chash:
                    raise DataConflictError(
                        f"TD-P2-04 原始观察身份冲突：observation_id={oid[:12]} ({me_key}, {basis}, {rx_dt.isoformat()}) 已存在不同业务内容"
                    )
                idempotent_ids.add(oid)
        return idempotent_ids

    def has_any_logical_batches(self, partition_key: str) -> bool:
        con = self._connect()
        try:
            row = con.execute(
                "SELECT 1 FROM logical_batches WHERE partition_key = ? LIMIT 1",
                [partition_key],
            ).fetchone()
            return row is not None
        finally:
            con.close()

    def list_committed_files(self, partition_key: str) -> list[str]:
        """P0-02: 仅返回属于 COMMITTED 逻辑批次的 Parquet 文件路径。"""
        con = self._connect()
        try:
            rows = con.execute(
                """
                SELECT bf.parquet_path
                FROM batch_files bf
                JOIN logical_batches lb ON bf.batch_id = lb.batch_id
                WHERE bf.partition_key = ? AND bf.status = 'COMMITTED' AND lb.status = 'COMMITTED'
                ORDER BY lb.created_at ASC
                """,
                [partition_key],
            ).fetchall()
            return [str(r[0]) for r in rows]
        finally:
            con.close()

    def list_committed_batches(self, partition_key: str | None = None) -> list[dict[str, Any]]:
        con = self._connect()
        try:
            if partition_key is not None:
                rows = con.execute(
                    """
                    SELECT batch_id, partition_key, parquet_path, row_count, file_sha256, status, created_at
                    FROM batch_manifest WHERE partition_key = ? AND status = 'COMMITTED'
                    ORDER BY created_at ASC
                    """,
                    [partition_key],
                ).fetchall()
            else:
                rows = con.execute(
                    """
                    SELECT batch_id, partition_key, parquet_path, row_count, file_sha256, status, created_at
                    FROM batch_manifest WHERE status = 'COMMITTED'
                    ORDER BY created_at ASC
                    """
                ).fetchall()
            return [
                {
                    "batch_id": r[0],
                    "partition_key": r[1],
                    "parquet_path": r[2],
                    "row_count": int(r[3]),
                    "file_sha256": r[4],
                    "status": r[5],
                    "created_at": r[6],
                }
                for r in rows
            ]
        finally:
            con.close()
