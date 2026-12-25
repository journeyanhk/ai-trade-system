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
from typing import Any, Callable, Iterator

from data.contracts import AvailabilityBasis, DataConflictError, DataContractError, compute_business_hash, validate_market_row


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
            rcols = {r[1] for r in con.execute("PRAGMA table_info(derived_revisions)").fetchall()}
            if "source_state_json" not in rcols:
                con.execute("ALTER TABLE derived_revisions ADD COLUMN source_state_json TEXT")
            lcols = {r[1] for r in con.execute("PRAGMA table_info(derived_lineage_events)").fetchall()}
            if "source_state_json" not in lcols:
                con.execute("ALTER TABLE derived_lineage_events ADD COLUMN source_state_json TEXT")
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
        source_state_json: str | None = None,
    ) -> None:
        con.execute(
            """
            INSERT OR IGNORE INTO derived_lineage_events
            (lineage_version_id, series_key, target_open, data_version_num, source_digest, lineage_json, lineage_available_time, lineage_recorded_at, source_state_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                source_state_json,
            ],
        )

    @staticmethod
    def _validate_source_component_state(
        *,
        source_component_state: dict[str, dict[str, Any]] | None,
        lineage_dict: dict[str, Any],
        source_digest: str,
    ) -> None:
        """FINAL-GATE-01-A: 发布前严格校验来源组件状态完整性、修订/哈希一致性及摘要匹配。"""
        if not source_component_state or not isinstance(source_component_state, dict):
            raise DataContractError("FINAL-GATE-01-A: source_component_state 缺失或为空，拒绝正式发布")
        expected_count = int(lineage_dict.get("expected_component_count", 0))
        event_count = int(lineage_dict.get("source_event_count", 0))
        if len(source_component_state) != event_count or len(source_component_state) != expected_count:
            raise DataContractError(
                f"FINAL-GATE-01-A: source_component_state 槽位数 ({len(source_component_state)}) "
                f"与血缘计数 ({event_count}/{expected_count}) 不一致"
            )
        ordered_keys = sorted(source_component_state)
        state_revs = [str(source_component_state[k]["revision_id"]) for k in ordered_keys]
        state_hashes = [str(source_component_state[k]["content_hash"]) for k in ordered_keys]
        lin_revs = [str(r) for r in lineage_dict.get("source_revision_ids", ())]
        lin_hashes = [str(h) for h in lineage_dict.get("source_content_hashes", ())]
        if state_revs != lin_revs:
            raise DataContractError("FINAL-GATE-01-A: source_component_state revision_id 列表与血缘不一致")
        if state_hashes != lin_hashes:
            raise DataContractError("FINAL-GATE-01-A: source_component_state content_hash 列表与血缘不一致")
        digest_payload = json.dumps(
            {
                "src_tf": lineage_dict["source_timeframe"],
                "tgt_tf": lineage_dict["target_timeframe"],
                "alg": lineage_dict["aggregation_algorithm_version"],
                "hashes": state_hashes,
                "revs": state_revs,
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        expected_digest = hashlib.sha256(digest_payload.encode("utf-8")).hexdigest()
        if source_digest != expected_digest or lineage_dict.get("source_digest") != expected_digest:
            raise DataContractError("FINAL-GATE-01-A: source_digest 与实际参与组件证据不一致")

    @staticmethod
    def _assert_not_regressing_source_state(
        candidate_state: dict[str, dict[str, Any]] | None,
        authoritative_state: dict[str, dict[str, Any]] | None,
        availability_basis: str,
    ) -> None:
        """R2-P0-02 / FINAL-GATE-01-B: 逐组件严格比对顺序证据；缺证据保守拒绝；同版本异值无论早晚均拒绝。"""
        if not candidate_state:
            raise DataContractError("FINAL-GATE-01-B: 候选来源顺序证据缺失，拒绝正式发布")
        if not authoritative_state:
            raise DataConflictError(
                "MIGRATION_REQUIRED: 已有正式版本缺少可信 source_state_json 顺序证据，保守拒绝未经证明的新增修订"
            )
        if set(candidate_state.keys()) != set(authoritative_state.keys()):
            raise DataConflictError(
                f"FINAL-GATE-01-B: 候选与权威来源时间槽集合不一致 ({sorted(candidate_state)} vs {sorted(authoritative_state)})"
            )
        for slot_key, auth in authoritative_state.items():
            cand = candidate_state[slot_key]
            c_vnum = int(cand.get("data_version_num", 0))
            a_vnum = int(auth.get("data_version_num", 0))
            if c_vnum < a_vnum:
                raise DataConflictError(
                    f"R2-P0-02: 拒绝反序物化回退来源状态 (slot={slot_key}, cand=v{c_vnum} < auth=v{a_vnum})"
                )
            if c_vnum == a_vnum and (
                cand.get("content_hash") != auth.get("content_hash")
                or cand.get("revision_id") != auth.get("revision_id")
            ):
                raise DataConflictError(
                    f"FINAL-GATE-01-B: 相同来源事件与版本号 (slot={slot_key}, v{c_vnum}) 内容或 revision_id 冲突"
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
        clock_fn: Callable[[], datetime] | None = None,
        source_component_state: dict[str, dict[str, Any]] | None = None,
    ) -> tuple[dict[str, Any], dict[str, Any], bool, bool]:
        """原子发布派生修订与血缘；published_at 为文件锁 + SQLite BEGIN IMMEDIATE 取得后的事务内最终发布准备时刻。"""
        # FINAL-GATE-01-A: 在任何数据库操作前严格校验组件状态证据与血缘摘要一致
        self._validate_source_component_state(
            source_component_state=source_component_state,
            lineage_dict=lineage_dict,
            source_digest=source_digest,
        )
        t_open_iso = _utc_iso(target_open)
        t_close_iso = _utc_iso(target_close)
        source_state_json = json.dumps(source_component_state, sort_keys=True, separators=(",", ":"))
        basis = str(record["availability_basis"])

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

                # 2) 读取当前最高业务版本及权威来源状态（旧库缺失 source_state_json 保守拒绝）
                latest_row = con.execute(
                    """
                    SELECT data_version_num, business_hash, record_json, source_state_json
                    FROM derived_revisions
                    WHERE series_key = ? AND target_open = ?
                    ORDER BY data_version_num DESC LIMIT 1
                    """,
                    [series_key, t_open_iso],
                ).fetchone()

                if latest_row is not None:
                    latest_state = json.loads(latest_row[3]) if latest_row[3] else None
                    latest_lin_state_row = con.execute(
                        """
                        SELECT source_state_json FROM derived_lineage_events
                        WHERE series_key = ? AND target_open = ? AND data_version_num = ?
                        ORDER BY lineage_available_time DESC, lineage_recorded_at DESC LIMIT 1
                        """,
                        [series_key, t_open_iso, int(latest_row[0])],
                    ).fetchone()
                    auth_state = (
                        json.loads(latest_lin_state_row[0])
                        if latest_lin_state_row and latest_lin_state_row[0]
                        else latest_state
                    )
                    self._assert_not_regressing_source_state(source_component_state, auth_state, basis)

                # FINAL-GATE-02: 仅在文件锁 + BEGIN IMMEDIATE + 冲突预检查全部完成后，读取最终事务内发布准备时刻
                published_at = clock_fn().astimezone(timezone.utc) if clock_fn is not None else materialized_at.astimezone(timezone.utc)
                published_at = max(published_at, materialized_at.astimezone(timezone.utc))

                working_record = copy.deepcopy(record)
                working_lin_avail = lineage_available_time.astimezone(timezone.utc)
                if basis == AvailabilityBasis.OBSERVED_LIVE.value:
                    eff_avail = max(working_record["available_time"].astimezone(timezone.utc), published_at)
                    eff_rx = max(working_record["received_time"].astimezone(timezone.utc), eff_avail, published_at)
                    working_record["available_time"] = eff_avail
                    working_record["received_time"] = eff_rx
                    working_lin_avail = max(working_lin_avail, eff_avail, eff_rx)
                mat_iso = _utc_iso(published_at)
                lin_avail_iso = _utc_iso(working_lin_avail)
                now_iso = _utc_iso(published_at)

                if latest_row is not None and latest_row[1] == business_hash:
                    # P1-02 / MTF-R1-16 / MTF-R2-07: 业务内容未变但血缘发生变化 -> 保持原业务版本号，仅追加独立血缘事件
                    vnum = int(latest_row[0])
                    lin_vid = hashlib.sha256(
                        f"{series_key}|{t_open_iso}|v{vnum}|{source_digest}".encode("utf-8")
                    ).hexdigest()
                    lin_payload = copy.deepcopy(lineage_dict)
                    lin_payload["lineage_version_id"] = lin_vid
                    lin_payload["lineage_available_time"] = lin_avail_iso
                    lin_payload["lineage_recorded_at"] = now_iso
                    lin_payload["materialized_at"] = mat_iso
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
                        source_state_json=source_state_json,
                    )
                    con.commit()
                    rec_out = _deserialize_record(latest_row[2])
                    lin_payload["aggregation_time"] = _parse_utc(_utc_iso(lineage_dict["aggregation_time"]))
                    return rec_out, lin_payload, False, True

                # 3) 新业务修订版本
                next_vnum = (int(latest_row[0]) + 1) if latest_row is not None else 1
                new_raw = {
                    k: v
                    for k, v in working_record.items()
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
                lin_payload["materialized_at"] = mat_iso

                con.execute(
                    """
                    INSERT INTO derived_revisions
                    (series_key, target_open, target_close, data_version_num, business_hash, record_json,
                     available_time, received_time, source_publish_time, materialized_at,
                     initial_lineage_version_id, created_at, source_state_json)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                        source_state_json,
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
                    source_state_json=source_state_json,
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
        """先按 target PIT 过滤再选最高可见业务版本，并独立按 lineage_available_time 选最新可见血缘（严禁未来兜底）。"""
        cutoff_iso = _utc_iso(effective_cutoff)
        where_parts = ["series_key = ?", "available_time <= ?"]
        params: list[Any] = [series_key, cutoff_iso]
        if availability_basis == AvailabilityBasis.OBSERVED_LIVE.value:
            where_parts.append("received_time <= ?")
            params.append(cutoff_iso)
        elif availability_basis == AvailabilityBasis.EXCHANGE_HISTORY_RECONSTRUCTED.value:
            where_parts.append("source_publish_time IS NOT NULL AND source_publish_time <= ?")
            params.append(cutoff_iso)
        else:
            raise DataContractError(f"R2-P1-02: 拒绝未知 availability_basis: {availability_basis!r}")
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
                # R2-P0-04 / MTF-R2-08: 严格 fail-closed，严禁无截止时间回退查询未来血缘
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
                    raise DataContractError(
                        f"R2-P0-04: 业务记录 {t_open_iso}/v{vnum} 在 cutoff={cutoff_iso} 下无合法可见血缘，拒绝回退未来血缘"
                    )
                rec_out = _deserialize_record(rjson)
                lin_out = json.loads(lin_row[0])
                if lin_out.get("aggregation_time"):
                    lin_out["aggregation_time"] = _parse_utc(lin_out["aggregation_time"])
                out.append((rec_out, copy.deepcopy(lin_out), bhash))
            return out
        finally:
            con.close()

    def query_lineage_audit(
        self,
        *,
        series_key: str,
        target_open: datetime | None = None,
    ) -> list[dict[str, Any]]:
        """R2-P1-02 / MTF-R2-11: 受控完整血缘事件审计（返回同一业务版本的全部独立血缘事件）。"""
        con = self._connect()
        try:
            if target_open is not None:
                rows = con.execute(
                    """
                    SELECT lineage_version_id, target_open, data_version_num, source_digest,
                           lineage_json, lineage_available_time, lineage_recorded_at
                    FROM derived_lineage_events
                    WHERE series_key = ? AND target_open = ?
                    ORDER BY lineage_available_time ASC, lineage_recorded_at ASC
                    """,
                    [series_key, _utc_iso(target_open)],
                ).fetchall()
            else:
                rows = con.execute(
                    """
                    SELECT lineage_version_id, target_open, data_version_num, source_digest,
                           lineage_json, lineage_available_time, lineage_recorded_at
                    FROM derived_lineage_events
                    WHERE series_key = ?
                    ORDER BY target_open ASC, lineage_available_time ASC, lineage_recorded_at ASC
                    """,
                    [series_key],
                ).fetchall()
            out: list[dict[str, Any]] = []
            for lid, to_iso, vnum, sdig, ljson, lavail, lrec in rows:
                payload = json.loads(ljson)
                out.append(
                    {
                        "lineage_version_id": lid,
                        "target_open": _parse_utc(to_iso),
                        "data_version_num": int(vnum),
                        "source_digest": sdig,
                        "lineage_available_time": _parse_utc(lavail),
                        "lineage_recorded_at": _parse_utc(lrec),
                        "source_revision_ids": tuple(payload.get("source_revision_ids", ())),
                        "source_content_hashes": tuple(payload.get("source_content_hashes", ())),
                        "aggregation_run_id": payload.get("aggregation_run_id"),
                        "aggregation_algorithm_version": payload.get("aggregation_algorithm_version"),
                    }
                )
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
