"""PHASE 2.4 独立可恢复的正式派生聚合存储（SQLite WAL + fcntl.flock）。"""

from __future__ import annotations

import copy
import fcntl
import hashlib
import json
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterator

from data.contracts import AvailabilityBasis, compute_business_hash, validate_market_row


def _utc_iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat()


def _parse_utc(val: str | None) -> datetime | None:
    if val is None:
        return None
    dt = datetime.fromisoformat(val)
    return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _json_default(obj: Any) -> Any:
    if isinstance(obj, datetime):
        return _utc_iso(obj)
    if isinstance(obj, Decimal):
        return str(obj)
    raise TypeError(f"Unsupported type for JSON serialization: {type(obj)!r}")


def _serialize_record(rec: dict[str, Any]) -> str:
    return json.dumps(rec, sort_keys=True, separators=(",", ":"), default=_json_default)


def _deserialize_record(raw_json: str) -> dict[str, Any]:
    data = json.loads(raw_json)
    for k in ("event_time", "open_time", "close_time", "available_time", "received_time", "source_publish_time"):
        if data.get(k) is not None:
            data[k] = _parse_utc(data[k])
    return copy.deepcopy(data)


def make_derived_series_key(
    *,
    exchange: str,
    market_type: str,
    symbol: str,
    data_type: str,
    source_timeframe: str,
    target_timeframe: str,
    availability_basis: str,
    trusted_data_zone: str,
    algorithm_version: str,
) -> str:
    payload = "|".join(
        [
            exchange,
            market_type,
            symbol,
            data_type,
            source_timeframe,
            target_timeframe,
            availability_basis,
            trusted_data_zone,
            algorithm_version,
        ]
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


class DerivedBarStore:
    """独立派生 OHLCV 存储：不可变业务修订 + 独立血缘事件 + 原子事务发布 + 重启恢复。"""

    def __init__(self, root_dir: Path) -> None:
        self.root_dir = Path(root_dir)
        self.root_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.root_dir / "derived_bars.db"
        self.lock_path = self.root_dir / "derived.lock"
        self._thread_lock = threading.RLock()
        self._init_schema()

    @contextmanager
    def _publish_lock(self) -> Iterator[None]:
        with self._thread_lock:
            with open(self.lock_path, "a+", encoding="utf-8") as fh:
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
                try:
                    yield
                finally:
                    fcntl.flock(fh.fileno(), fcntl.LOCK_UN)

    def _connect(self) -> sqlite3.Connection:
        con = sqlite3.connect(str(self.db_path), timeout=30.0)
        con.execute("PRAGMA journal_mode=WAL")
        return con

    def _init_schema(self) -> None:
        con = self._connect()
        try:
            con.executescript(
                """
                CREATE TABLE IF NOT EXISTS derived_revisions (
                    series_key TEXT NOT NULL,
                    target_open TEXT NOT NULL,
                    target_close TEXT NOT NULL,
                    data_version_num INTEGER NOT NULL,
                    business_hash TEXT NOT NULL,
                    record_json TEXT NOT NULL,
                    available_time TEXT NOT NULL,
                    received_time TEXT NOT NULL,
                    source_publish_time TEXT,
                    materialized_at TEXT NOT NULL,
                    initial_lineage_version_id TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    PRIMARY KEY (series_key, target_open, data_version_num)
                );

                CREATE TABLE IF NOT EXISTS derived_lineage_events (
                    lineage_version_id TEXT PRIMARY KEY,
                    series_key TEXT NOT NULL,
                    target_open TEXT NOT NULL,
                    data_version_num INTEGER NOT NULL,
                    source_digest TEXT NOT NULL,
                    lineage_json TEXT NOT NULL,
                    lineage_available_time TEXT NOT NULL,
                    lineage_recorded_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_derived_lin_lookup
                    ON derived_lineage_events (series_key, target_open, data_version_num, lineage_available_time);
                """
            )
            con.commit()
        finally:
            con.close()

    def _insert_lineage_in_tx(
        self,
        con: sqlite3.Connection,
        *,
        lineage_version_id: str,
        series_key: str,
        target_open_iso: str,
        vnum: int,
        source_digest: str,
        lineage_json: str,
        lineage_available_iso: str,
        lineage_recorded_iso: str,
    ) -> None:
        con.execute(
            """
            INSERT OR IGNORE INTO derived_lineage_events
            (lineage_version_id, series_key, target_open, data_version_num, source_digest, lineage_json, lineage_available_time, lineage_recorded_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                lineage_version_id,
                series_key,
                target_open_iso,
                vnum,
                source_digest,
                lineage_json,
                lineage_available_iso,
                lineage_recorded_iso,
            ],
        )

    def publish_revision(
        self,
        *,
        series_key: str,
        target_open: datetime,
        target_close: datetime,
        record: dict[str, Any],
        lineage_dict: dict[str, Any],
        business_hash: str,
        source_digest: str,
        materialized_at: datetime,
        lineage_available_time: datetime,
    ) -> tuple[dict[str, Any], dict[str, Any], bool, bool]:
        """原子发布派生修订与血缘；返回 (record, lineage_dict, content_changed, lineage_changed)。"""
        t_open_iso = _utc_iso(target_open)
        t_close_iso = _utc_iso(target_close)
        mat_iso = _utc_iso(materialized_at)
        lin_avail_iso = _utc_iso(lineage_available_time)
        now_iso = _utc_iso(datetime.now(timezone.utc))

        with self._publish_lock():
            con = self._connect()
            try:
                con.execute("BEGIN IMMEDIATE")

                # 1) MTF-R1-05: 检查历史上是否已存在完全相同的 (business_hash, source_digest) -> 幂等跳过，绝不制造虚假 v4
                dup_row = con.execute(
                    """
                    SELECT r.data_version_num, r.record_json, l.lineage_json
                    FROM derived_revisions r
                    JOIN derived_lineage_events l
                      ON r.series_key = l.series_key
                     AND r.target_open = l.target_open
                     AND r.data_version_num = l.data_version_num
                    WHERE r.series_key = ? AND r.target_open = ?
                      AND r.business_hash = ? AND l.source_digest = ?
                    LIMIT 1
                    """,
                    [series_key, t_open_iso, business_hash, source_digest],
                ).fetchone()
                if dup_row is not None:
                    con.commit()
                    rec_out = _deserialize_record(dup_row[1])
                    lin_out = json.loads(dup_row[2])
                    lin_out["aggregation_time"] = _parse_utc(lin_out["aggregation_time"])
                    return rec_out, copy.deepcopy(lin_out), False, False

                # 2) 读取当前最高业务版本
                latest_row = con.execute(
                    """
                    SELECT data_version_num, business_hash, record_json
                    FROM derived_revisions
                    WHERE series_key = ? AND target_open = ?
                    ORDER BY data_version_num DESC LIMIT 1
                    """,
                    [series_key, t_open_iso],
                ).fetchone()

                if latest_row is not None and latest_row[1] == business_hash:
                    # P1-02 / MTF-R1-16: 业务内容未变但血缘发生变化 -> 保持原业务版本号，仅追加独立血缘事件
                    vnum = int(latest_row[0])
                    lin_vid = hashlib.sha256(
                        f"{series_key}|{t_open_iso}|v{vnum}|{source_digest}".encode("utf-8")
                    ).hexdigest()
                    lin_payload = copy.deepcopy(lineage_dict)
                    lin_payload["lineage_version_id"] = lin_vid
                    lin_payload["lineage_available_time"] = lin_avail_iso
                    lin_payload["lineage_recorded_at"] = now_iso
                    self._insert_lineage_in_tx(
                        con,
                        lineage_version_id=lin_vid,
                        series_key=series_key,
                        target_open_iso=t_open_iso,
                        vnum=vnum,
                        source_digest=source_digest,
                        lineage_json=_serialize_record(lin_payload),
                        lineage_available_iso=lin_avail_iso,
                        lineage_recorded_iso=now_iso,
                    )
                    con.commit()
                    rec_out = _deserialize_record(latest_row[2])
                    lin_payload["aggregation_time"] = _parse_utc(_utc_iso(lineage_dict["aggregation_time"]))
                    return rec_out, lin_payload, False, True

                # 3) 新业务修订版本
                next_vnum = (int(latest_row[0]) + 1) if latest_row is not None else 1
                new_raw = {
                    k: v
                    for k, v in record.items()
                    if k not in {"content_hash", "revision_id", "data_version_num"}
                }
                new_raw["data_version"] = f"v{next_vnum}"
                validated = validate_market_row("ohlcv", new_raw)
                final_biz_hash = compute_business_hash("ohlcv", validated)
                lin_vid = hashlib.sha256(
                    f"{series_key}|{t_open_iso}|v{next_vnum}|{source_digest}".encode("utf-8")
                ).hexdigest()
                lin_payload = copy.deepcopy(lineage_dict)
                lin_payload["lineage_version_id"] = lin_vid
                lin_payload["lineage_available_time"] = lin_avail_iso
                lin_payload["lineage_recorded_at"] = now_iso

                con.execute(
                    """
                    INSERT INTO derived_revisions
                    (series_key, target_open, target_close, data_version_num, business_hash, record_json,
                     available_time, received_time, source_publish_time, materialized_at,
                     initial_lineage_version_id, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        series_key,
                        t_open_iso,
                        t_close_iso,
                        next_vnum,
                        final_biz_hash,
                        _serialize_record(validated),
                        _utc_iso(validated["available_time"]),
                        _utc_iso(validated["received_time"]),
                        _utc_iso(validated["source_publish_time"]) if validated.get("source_publish_time") else None,
                        mat_iso,
                        lin_vid,
                        now_iso,
                    ],
                )
                self._insert_lineage_in_tx(
                    con,
                    lineage_version_id=lin_vid,
                    series_key=series_key,
                    target_open_iso=t_open_iso,
                    vnum=next_vnum,
                    source_digest=source_digest,
                    lineage_json=_serialize_record(lin_payload),
                    lineage_available_iso=lin_avail_iso,
                    lineage_recorded_iso=now_iso,
                )
                con.commit()
                lin_payload["aggregation_time"] = _parse_utc(_utc_iso(lineage_dict["aggregation_time"]))
                return copy.deepcopy(validated), lin_payload, True, True
            except Exception:
                con.rollback()
                raise
            finally:
                con.close()

    def query_point_in_time(
        self,
        *,
        series_key: str,
        availability_basis: str,
        effective_cutoff: datetime,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
    ) -> list[tuple[dict[str, Any], dict[str, Any], str]]:
        """先按 target PIT 过滤再选最高可见业务版本，并独立按 lineage_available_time 选最新可见血缘。"""
        cutoff_iso = _utc_iso(effective_cutoff)
        where_parts = ["series_key = ?", "available_time <= ?"]
        params: list[Any] = [series_key, cutoff_iso]
        if availability_basis == AvailabilityBasis.OBSERVED_LIVE.value:
            where_parts.append("received_time <= ?")
            params.append(cutoff_iso)
        elif availability_basis == AvailabilityBasis.EXCHANGE_HISTORY_RECONSTRUCTED.value:
            where_parts.append("source_publish_time IS NOT NULL AND source_publish_time <= ?")
            params.append(cutoff_iso)
        if start_time is not None:
            where_parts.append("target_open >= ?")
            params.append(_utc_iso(start_time))
        if end_time is not None:
            where_parts.append("target_open < ?")
            params.append(_utc_iso(end_time))

        sql = f"""
            SELECT target_open, data_version_num, business_hash, record_json
            FROM derived_revisions
            WHERE {' AND '.join(where_parts)}
            ORDER BY target_open ASC, data_version_num DESC
        """
        con = self._connect()
        try:
            rows = con.execute(sql, params).fetchall()
            chosen: dict[str, tuple[int, str, str]] = {}
            for t_open_iso, vnum, bhash, rjson in rows:
                if t_open_iso not in chosen:
                    chosen[t_open_iso] = (int(vnum), str(bhash), str(rjson))

            out: list[tuple[dict[str, Any], dict[str, Any], str]] = []
            for t_open_iso in sorted(chosen):
                vnum, bhash, rjson = chosen[t_open_iso]
                # P1-02: 独立血缘可见性选择（07:00 不得提前看到 07:30 才产生的血缘）
                lin_row = con.execute(
                    """
                    SELECT lineage_json FROM derived_lineage_events
                    WHERE series_key = ? AND target_open = ? AND data_version_num = ?
                      AND lineage_available_time <= ?
                    ORDER BY lineage_available_time DESC, lineage_recorded_at DESC
                    LIMIT 1
                    """,
                    [series_key, t_open_iso, vnum, cutoff_iso],
                ).fetchone()
                if lin_row is None:
                    lin_row = con.execute(
                        """
                        SELECT lineage_json FROM derived_lineage_events
                        WHERE series_key = ? AND target_open = ? AND data_version_num = ?
                        ORDER BY lineage_available_time ASC LIMIT 1
                        """,
                        [series_key, t_open_iso, vnum],
                    ).fetchone()
                rec_out = _deserialize_record(rjson)
                lin_out = json.loads(lin_row[0]) if lin_row else {}
                if lin_out.get("aggregation_time"):
                    lin_out["aggregation_time"] = _parse_utc(lin_out["aggregation_time"])
                out.append((rec_out, copy.deepcopy(lin_out), bhash))
            return out
        finally:
            con.close()

    def query_revision_audit(
        self,
        *,
        series_key: str,
        target_open: datetime | None = None,
    ) -> list[tuple[dict[str, Any], dict[str, Any], str]]:
        con = self._connect()
        try:
            if target_open is not None:
                rows = con.execute(
                    """
                    SELECT r.target_open, r.data_version_num, r.business_hash, r.record_json, l.lineage_json
                    FROM derived_revisions r
                    LEFT JOIN derived_lineage_events l ON r.initial_lineage_version_id = l.lineage_version_id
                    WHERE r.series_key = ? AND r.target_open = ?
                    ORDER BY r.data_version_num ASC
                    """,
                    [series_key, _utc_iso(target_open)],
                ).fetchall()
            else:
                rows = con.execute(
                    """
                    SELECT r.target_open, r.data_version_num, r.business_hash, r.record_json, l.lineage_json
                    FROM derived_revisions r
                    LEFT JOIN derived_lineage_events l ON r.initial_lineage_version_id = l.lineage_version_id
                    WHERE r.series_key = ?
                    ORDER BY r.target_open ASC, r.data_version_num ASC
                    """,
                    [series_key],
                ).fetchall()
            out: list[tuple[dict[str, Any], dict[str, Any], str]] = []
            for _to, _vn, bhash, rjson, ljson in rows:
                rec_out = _deserialize_record(rjson)
                lin_out = json.loads(ljson) if ljson else {}
                if lin_out.get("aggregation_time"):
                    lin_out["aggregation_time"] = _parse_utc(lin_out["aggregation_time"])
                out.append((rec_out, copy.deepcopy(lin_out), str(bhash)))
            return out
        finally:
            con.close()
