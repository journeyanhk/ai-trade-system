"""PHASE 2.3 增量历史指纹索引、四重身份分离与单分区写入协调 (TD-P2-03, TD-P2-04)。"""

from __future__ import annotations

import fcntl
import hashlib
import json
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

from data.contracts import DataConflictError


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


def compute_business_hash(data_type: str, rec: dict[str, Any]) -> str:
    """计算排除版本号与观察元数据的纯业务内容哈希（用于 TD-P2-04 原始观察幂等与冲突判定）。"""
    if data_type == "ohlcv":
        sig: Any = [
            rec["open"], rec["high"], rec["low"], rec["close"],
            rec["volume"], rec.get("quote_volume"), rec.get("trade_count"), rec["is_final"],
        ]
    elif data_type == "funding_rate":
        sig = [rec["funding_rate"], rec["rate_kind"], rec["is_final"]]
    elif data_type == "spread":
        sig = [rec["bid_price"], rec["ask_price"], rec["is_final"]]
    else:
        sig = [rec["content_hash"]]
    raw = json.dumps(sig, separators=(",", ":"), default=str)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


class PartitionIndexStore:
    """受控增量指纹与原始观察身份索引（SQLite WAL + 单分区文件锁 + 线程锁）。"""

    def __init__(self, index_db_path: Path) -> None:
        self.index_db_path = Path(index_db_path)
        self.index_db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock_dir = self.index_db_path.parent / "partition_locks"
        self._lock_dir.mkdir(parents=True, exist_ok=True)
        self._thread_locks_guard = threading.Lock()
        self._thread_locks: dict[str, threading.RLock] = {}
        self._lock_depth: dict[tuple[int, str], int] = {}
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
                    PRIMARY KEY (market_event_key, availability_basis, data_version_num)
                );
                CREATE INDEX IF NOT EXISTS idx_rev_event
                    ON revision_index(market_event_key);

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
    ) -> dict[str, list[tuple[int, tuple[Any, ...], str, datetime]]]:
        """O(batch_size) 增量读取指定市场事件的修订索引，避免扫描全部历史 Parquet。"""
        if not market_event_keys:
            return {}
        unique_keys = list(dict.fromkeys(market_event_keys))
        out: dict[str, list[tuple[int, tuple[Any, ...], str, datetime]]] = {}
        con = self._connect()
        try:
            # 分块查询避免超出 SQLite 绑定参数上限
            for i in range(0, len(unique_keys), 500):
                chunk = unique_keys[i : i + 500]
                placeholders = ",".join("?" for _ in chunk)
                rows = con.execute(
                    f"""
                    SELECT market_event_key, data_version_num, biz_sig_json, availability_basis, first_rx
                    FROM revision_index
                    WHERE market_event_key IN ({placeholders})
                    ORDER BY data_version_num ASC
                    """,
                    chunk,
                ).fetchall()
                for r in rows:
                    sig = tuple(json.loads(r[2]))
                    rx = datetime.fromisoformat(r[4]).astimezone(timezone.utc)
                    out.setdefault(r[0], []).append((int(r[1]), sig, str(r[3]), rx))
            return out
        finally:
            con.close()

    def load_fingerprints_for_events(
        self, market_event_keys: list[str]
    ) -> dict[tuple[str, int], tuple[str, datetime]]:
        """返回 (market_event_key, data_version_num) -> (content_hash, first_rx)。"""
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
        """校验 (observation_id, market_event_key, availability_basis, received_time, content_hash)。

        返回已完全幂等存在的 observation_id 集合；若同 observation_id 内容不同，抛出 DataConflictError (TD-P2-04)。
        """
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

    def commit_batch_records(
        self,
        *,
        batch_id: str,
        partition_key: str,
        parquet_path: Path,
        row_count: int,
        file_sha256: str,
        entries: list[dict[str, Any]],
    ) -> None:
        """在单事务中原子提交 batch_manifest、observation_index 与 revision_index。"""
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
                    "SELECT content_hash, data_version_num FROM observation_index WHERE observation_id = ?",
                    [oid],
                ).fetchone()
                if row_obs is not None:
                    if row_obs[0] != obs_hash and int(row_obs[1]) == vnum:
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
                    SELECT content_hash, first_rx FROM revision_index
                    WHERE market_event_key = ? AND availability_basis = ? AND data_version_num = ?
                    """,
                    [me_key, basis, vnum],
                ).fetchone()
                if row_rev is None:
                    con.execute(
                        """
                        INSERT INTO revision_index
                        (market_event_key, availability_basis, data_version_num, content_hash, biz_sig_json, first_rx)
                        VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        [me_key, basis, vnum, chash, sig_json, rx_iso],
                    )
                else:
                    if row_rev[0] != chash:
                        raise DataConflictError(
                            f"修订索引版本冲突: ({me_key}, {basis}, v{vnum})"
                        )
                    old_first = datetime.fromisoformat(row_rev[1]).astimezone(timezone.utc)
                    new_rx = ent["received_time"].astimezone(timezone.utc)
                    if new_rx < old_first:
                        con.execute(
                            """
                            UPDATE revision_index SET first_rx = ?
                            WHERE market_event_key = ? AND availability_basis = ? AND data_version_num = ?
                            """,
                            [new_rx.isoformat(), me_key, basis, vnum],
                        )

            con.execute(
                """
                INSERT OR REPLACE INTO batch_manifest
                (batch_id, partition_key, parquet_path, row_count, file_sha256, status, created_at)
                VALUES (?, ?, ?, ?, ?, 'COMMITTED', ?)
                """,
                [batch_id, partition_key, str(parquet_path), row_count, file_sha256, now_iso],
            )
            con.commit()
        except Exception:
            con.rollback()
            raise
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
