"""PHASE 2.7 数据集版本与不可变 Manifest 持久化存储（SQLite WAL + fcntl.flock + RLock）。"""

from __future__ import annotations

import contextlib
import fcntl
import json
import sqlite3
import threading
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterator

from core.security import DataZone
from data.contracts import DataConflictError, DataContractError
from data.datasets.models import (
    DataQualification,
    DatasetLifecycleStatus,
    DatasetManifest,
    DatasetOriginType,
    DatasetSeriesSpec,
    DatasetVersionRecord,
    ExploratoryLatencyModel,
    ManifestFileRef,
    ManifestRecordEntry,
    QualityReportBinding,
    canonical_json_bytes,
    file_sha256_hex,
    require_utc,
    sha256_hex,
)


def _decode_canonical(obj: Any) -> Any:
    if isinstance(obj, list):
        return [_decode_canonical(x) for x in obj]
    if isinstance(obj, dict):
        if len(obj) == 1 and "__decimal__" in obj:
            return Decimal(str(obj["__decimal__"]))
        if len(obj) == 1 and "__utc__" in obj:
            return datetime.fromisoformat(str(obj["__utc__"])).astimezone(timezone.utc)
        return {k: _decode_canonical(v) for k, v in obj.items()}
    return obj


def _manifest_from_json(raw_json: str) -> DatasetManifest:
    data = _decode_canonical(json.loads(raw_json))
    specs = tuple(
        DatasetSeriesSpec(
            exchange=s["exchange"],
            market_type=s["market_type"],
            symbol=s["symbol"],
            data_type=s["data_type"],
            timeframe=s["timeframe"],
            origin_type=DatasetOriginType(s["origin_type"]),
            source_timeframe=s.get("source_timeframe"),
            aggregation_algorithm_version=s.get("aggregation_algorithm_version"),
        )
        for s in data["series_specs"]
    )
    records = tuple(
        ManifestRecordEntry(
            exchange=r["exchange"],
            market_type=r["market_type"],
            symbol=r["symbol"],
            data_type=r["data_type"],
            timeframe=r["timeframe"],
            event_time=r["event_time"],
            subtype=r["subtype"],
            availability_basis=r["availability_basis"],
            data_version_num=int(r["data_version_num"]),
            revision_id=r["revision_id"],
            content_hash=r["content_hash"],
            available_time=r["available_time"],
            received_time=r.get("received_time"),
            source_publish_time=r.get("source_publish_time"),
            is_final=bool(r["is_final"]),
            origin_type=DatasetOriginType(r["origin_type"]),
            source_identity=r["source_identity"],
            file_path=r.get("file_path"),
            batch_id=r.get("batch_id"),
            source_timeframe=r.get("source_timeframe"),
            aggregation_algorithm_version=r.get("aggregation_algorithm_version"),
            lineage_event_id=r.get("lineage_event_id"),
            lineage_available_time=r.get("lineage_available_time"),
            component_revisions=tuple(r.get("component_revisions") or ()),
            lineage_history=tuple(r.get("lineage_history") or ()),
            payload_json=r.get("payload_json") or "",
        )
        for r in data["records"]
    )
    file_refs = tuple(
        ManifestFileRef(
            file_path=f["file_path"],
            file_sha256=f["file_sha256"],
            batch_id=f.get("batch_id"),
            row_count=f.get("row_count"),
        )
        for f in data.get("file_refs") or ()
    )
    quality_bindings = tuple(
        QualityReportBinding(
            report_id=q["report_id"],
            report_content_digest=q["report_content_digest"],
            detector_version=q["detector_version"],
            threshold_policy_digest=q["threshold_policy_digest"],
            quality_status=q["quality_status"],
            coverage_status=q["coverage_status"],
            coverage_verified=bool(q["coverage_verified"]),
            exchange=q["exchange"],
            market_type=q["market_type"],
            symbol=q["symbol"],
            data_type=q["data_type"],
            timeframe=q["timeframe"],
            window_start=q["window_start"],
            window_end=q["window_end"],
            completeness_ratio=q.get("completeness_ratio"),
            missing_slots=int(q.get("missing_slots") or 0),
            critical_count=int(q.get("critical_count") or 0),
            warning_count=int(q.get("warning_count") or 0),
            query_mode=q.get("query_mode"),
            trusted_data_zone=q.get("trusted_data_zone"),
            effective_cutoff=q.get("effective_cutoff"),
            input_evidence_digest=q.get("input_evidence_digest"),
        )
        for q in data.get("quality_bindings") or ()
    )
    lat_raw = data.get("latency_model")
    lat = (
        ExploratoryLatencyModel(
            latency_model_version=lat_raw["latency_model_version"],
            configured_latency_seconds=lat_raw["configured_latency_seconds"],
            assumption_version=lat_raw["assumption_version"],
            notes=lat_raw.get("notes") or "",
        )
        if lat_raw is not None
        else None
    )
    return DatasetManifest(
        dataset_schema_version=data["dataset_schema_version"],
        dataset_name=data["dataset_name"],
        dataset_purpose=data["dataset_purpose"],
        data_qualification=DataQualification(data["data_qualification"]),
        data_zone=DataZone(data["data_zone"]),
        query_mode=data["query_mode"],
        research_as_of=data["research_as_of"],
        data_cutoff=data["data_cutoff"],
        window_start=data["window_start"],
        window_end=data["window_end"],
        asset_universe_version_id=data.get("asset_universe_version_id"),
        source_identity=data["source_identity"],
        algorithm_version=data["algorithm_version"],
        assumption_version=data["assumption_version"],
        series_specs=specs,
        records=records,
        file_refs=file_refs,
        quality_bindings=quality_bindings,
        latency_model=lat,
        asset_universe_digest=data.get("asset_universe_digest"),
        asset_universe_rule_version=data.get("asset_universe_rule_version"),
        unverified_series_keys=tuple(data.get("unverified_series_keys") or ()),
    )


class DatasetVersionStore:
    """持久化数据集版本生命周期与不可变 Manifest（严禁静默覆盖或删除历史版本）。"""

    _thread_locks: dict[str, threading.RLock] = {}
    _global_lock = threading.Lock()

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock_path = self.db_path.with_suffix(".lock")
        key = str(self.db_path.resolve())
        with self._global_lock:
            if key not in self._thread_locks:
                self._thread_locks[key] = threading.RLock()
            self._rlock = self._thread_locks[key]
        self._init_schema()

    @contextlib.contextmanager
    def _file_lock(self) -> Iterator[None]:
        with self._rlock:
            with open(self._lock_path, "a+") as lf:
                fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
                try:
                    yield
                finally:
                    fcntl.flock(lf.fileno(), fcntl.LOCK_UN)

    def _connect(self) -> sqlite3.Connection:
        con = sqlite3.connect(str(self.db_path), timeout=30.0)
        con.execute("PRAGMA journal_mode=WAL")
        return con

    def _init_schema(self) -> None:
        with self._file_lock():
            con = self._connect()
            try:
                con.executescript(
                    """
                    CREATE TABLE IF NOT EXISTS dataset_versions (
                        dataset_version_id TEXT PRIMARY KEY,
                        dataset_name TEXT NOT NULL,
                        dataset_schema_version TEXT NOT NULL,
                        dataset_purpose TEXT NOT NULL,
                        data_qualification TEXT NOT NULL,
                        status TEXT NOT NULL,
                        created_at TEXT NOT NULL,
                        created_by TEXT NOT NULL,
                        research_as_of TEXT NOT NULL,
                        data_cutoff TEXT NOT NULL,
                        window_start TEXT NOT NULL,
                        window_end TEXT NOT NULL,
                        data_zone TEXT NOT NULL,
                        query_mode TEXT NOT NULL,
                        asset_universe_version_id TEXT,
                        source_identity TEXT NOT NULL,
                        manifest_digest TEXT NOT NULL,
                        algorithm_version TEXT NOT NULL,
                        assumption_version TEXT NOT NULL,
                        quality_policy_digest TEXT,
                        quality_report_ids_json TEXT NOT NULL DEFAULT '[]',
                        parent_dataset_version_id TEXT,
                        superseded_by_version_id TEXT,
                        invalidation_reason TEXT,
                        record_count INTEGER NOT NULL DEFAULT 0,
                        file_count INTEGER NOT NULL DEFAULT 0
                    );
                    CREATE INDEX IF NOT EXISTS idx_dsv_zone_status
                        ON dataset_versions(data_zone, status, created_at);

                    CREATE TABLE IF NOT EXISTS dataset_manifests (
                        dataset_version_id TEXT PRIMARY KEY,
                        manifest_digest TEXT NOT NULL,
                        manifest_json TEXT NOT NULL,
                        FOREIGN KEY(dataset_version_id) REFERENCES dataset_versions(dataset_version_id)
                    );
                    """
                )
                con.commit()
            finally:
                con.close()

    def _row_to_record(self, r: tuple[Any, ...]) -> DatasetVersionRecord:
        return DatasetVersionRecord(
            dataset_version_id=r[0],
            dataset_name=r[1],
            dataset_schema_version=r[2],
            dataset_purpose=r[3],
            data_qualification=DataQualification(r[4]),
            status=DatasetLifecycleStatus(r[5]),
            created_at=datetime.fromisoformat(r[6]).astimezone(timezone.utc),
            created_by=r[7],
            research_as_of=datetime.fromisoformat(r[8]).astimezone(timezone.utc),
            data_cutoff=datetime.fromisoformat(r[9]).astimezone(timezone.utc),
            window_start=datetime.fromisoformat(r[10]).astimezone(timezone.utc),
            window_end=datetime.fromisoformat(r[11]).astimezone(timezone.utc),
            data_zone=DataZone(r[12]),
            query_mode=r[13],
            asset_universe_version_id=r[14],
            source_identity=r[15],
            manifest_digest=r[16],
            algorithm_version=r[17],
            assumption_version=r[18],
            quality_policy_digest=r[19],
            quality_report_ids=tuple(json.loads(r[20] or "[]")),
            parent_dataset_version_id=r[21],
            superseded_by_version_id=r[22],
            invalidation_reason=r[23],
            record_count=int(r[24]),
            file_count=int(r[25]),
        )

    def create_building_version(
        self,
        *,
        dataset_version_id: str,
        dataset_name: str,
        dataset_schema_version: str,
        dataset_purpose: str,
        data_qualification: DataQualification,
        created_at: datetime,
        created_by: str,
        research_as_of: datetime,
        data_cutoff: datetime,
        window_start: datetime,
        window_end: datetime,
        data_zone: DataZone,
        query_mode: str,
        asset_universe_version_id: str | None,
        source_identity: str,
        algorithm_version: str,
        assumption_version: str,
        parent_dataset_version_id: str | None = None,
    ) -> None:
        """模块 J: 原子创建 BUILDING 状态占位版本（未完成前禁止正式查询）。"""
        with self._file_lock():
            con = self._connect()
            try:
                con.execute("BEGIN IMMEDIATE")
                existing = con.execute(
                    "SELECT status FROM dataset_versions WHERE dataset_version_id = ?",
                    [dataset_version_id],
                ).fetchone()
                if existing is not None:
                    raise DataConflictError(
                        f"PHASE 2.7: 数据集版本 {dataset_version_id!r} 已存在（status={existing[0]}），禁止覆盖"
                    )
                con.execute(
                    """
                    INSERT INTO dataset_versions
                    (dataset_version_id, dataset_name, dataset_schema_version, dataset_purpose,
                     data_qualification, status, created_at, created_by, research_as_of, data_cutoff,
                     window_start, window_end, data_zone, query_mode, asset_universe_version_id,
                     source_identity, manifest_digest, algorithm_version, assumption_version,
                     parent_dataset_version_id)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?)
                    """,
                    [
                        dataset_version_id,
                        dataset_name,
                        dataset_schema_version,
                        dataset_purpose,
                        data_qualification.value,
                        DatasetLifecycleStatus.BUILDING.value,
                        require_utc(created_at, "created_at").isoformat(timespec="microseconds"),
                        created_by,
                        require_utc(research_as_of, "research_as_of").isoformat(timespec="microseconds"),
                        require_utc(data_cutoff, "data_cutoff").isoformat(timespec="microseconds"),
                        require_utc(window_start, "window_start").isoformat(timespec="microseconds"),
                        require_utc(window_end, "window_end").isoformat(timespec="microseconds"),
                        data_zone.value,
                        query_mode,
                        asset_universe_version_id,
                        source_identity,
                        algorithm_version,
                        assumption_version,
                        parent_dataset_version_id,
                    ],
                )
                con.commit()
            except Exception:
                con.rollback()
                raise
            finally:
                con.close()

    def mark_failed(self, dataset_version_id: str, reason: str) -> None:
        with self._file_lock():
            con = self._connect()
            try:
                con.execute("BEGIN IMMEDIATE")
                row = con.execute(
                    "SELECT status FROM dataset_versions WHERE dataset_version_id = ?",
                    [dataset_version_id],
                ).fetchone()
                if row is None:
                    raise DataContractError(f"PHASE 2.7: 不存在的数据集版本 {dataset_version_id!r}")
                if row[0] == DatasetLifecycleStatus.FROZEN.value:
                    raise DataConflictError("PHASE 2.7: 已冻结版本禁止标记为 FAILED")
                con.execute(
                    "UPDATE dataset_versions SET status = ?, invalidation_reason = ? WHERE dataset_version_id = ?",
                    [DatasetLifecycleStatus.FAILED.value, reason, dataset_version_id],
                )
                con.commit()
            except Exception:
                con.rollback()
                raise
            finally:
                con.close()

    def commit_frozen_manifest(
        self,
        *,
        dataset_version_id: str,
        manifest: DatasetManifest,
        created_at: datetime,
        created_by: str,
        parent_dataset_version_id: str | None = None,
    ) -> DatasetVersionRecord:
        """模块 J: 单事务原子发布 FROZEN 版本与不可变 Manifest；同 ID 同摘要幂等，异摘要冲突。"""
        raw_bytes = canonical_json_bytes(manifest.to_canonical_content_dict())
        computed_digest = sha256_hex(raw_bytes)
        if computed_digest != manifest.manifest_digest:
            raise DataContractError("PHASE 2.7: Manifest 摘要重算不一致")
        raw_json = raw_bytes.decode("utf-8")
        qr_ids = [q.report_id for q in manifest.quality_bindings]
        q_policy = (
            manifest.quality_bindings[0].threshold_policy_digest
            if manifest.quality_bindings
            else None
        )

        with self._file_lock():
            con = self._connect()
            try:
                con.execute("BEGIN IMMEDIATE")
                existing = con.execute(
                    "SELECT status, manifest_digest FROM dataset_versions WHERE dataset_version_id = ?",
                    [dataset_version_id],
                ).fetchone()
                if existing is not None:
                    ex_status, ex_digest = existing[0], existing[1]
                    if ex_status == DatasetLifecycleStatus.FROZEN.value:
                        if ex_digest == manifest.manifest_digest:
                            con.commit()
                            return self._get_record_unlocked(con, dataset_version_id)
                        raise DataConflictError(
                            f"DSV-10: 数据集版本 {dataset_version_id!r} 已冻结且内容摘要冲突 "
                            f"({ex_digest[:12]} != {manifest.manifest_digest[:12]})"
                        )
                    if ex_status != DatasetLifecycleStatus.BUILDING.value:
                        raise DataConflictError(
                            f"PHASE 2.7: 数据集版本 {dataset_version_id!r} 当前状态 {ex_status} 不允许发布为 FROZEN"
                        )
                    con.execute(
                        """
                        UPDATE dataset_versions
                        SET status = ?, manifest_digest = ?, quality_policy_digest = ?,
                            quality_report_ids_json = ?, record_count = ?, file_count = ?
                        WHERE dataset_version_id = ?
                        """,
                        [
                            DatasetLifecycleStatus.FROZEN.value,
                            manifest.manifest_digest,
                            q_policy,
                            json.dumps(qr_ids, ensure_ascii=False),
                            len(manifest.records),
                            len(manifest.file_refs),
                            dataset_version_id,
                        ],
                    )
                else:
                    con.execute(
                        """
                        INSERT INTO dataset_versions
                        (dataset_version_id, dataset_name, dataset_schema_version, dataset_purpose,
                         data_qualification, status, created_at, created_by, research_as_of, data_cutoff,
                         window_start, window_end, data_zone, query_mode, asset_universe_version_id,
                         source_identity, manifest_digest, algorithm_version, assumption_version,
                         quality_policy_digest, quality_report_ids_json, parent_dataset_version_id,
                         record_count, file_count)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        [
                            dataset_version_id,
                            manifest.dataset_name,
                            manifest.dataset_schema_version,
                            manifest.dataset_purpose,
                            manifest.data_qualification.value,
                            DatasetLifecycleStatus.FROZEN.value,
                            require_utc(created_at, "created_at").isoformat(timespec="microseconds"),
                            created_by,
                            manifest.research_as_of.isoformat(timespec="microseconds"),
                            manifest.data_cutoff.isoformat(timespec="microseconds"),
                            manifest.window_start.isoformat(timespec="microseconds"),
                            manifest.window_end.isoformat(timespec="microseconds"),
                            manifest.data_zone.value,
                            manifest.query_mode,
                            manifest.asset_universe_version_id,
                            manifest.source_identity,
                            manifest.manifest_digest,
                            manifest.algorithm_version,
                            manifest.assumption_version,
                            q_policy,
                            json.dumps(qr_ids, ensure_ascii=False),
                            parent_dataset_version_id,
                            len(manifest.records),
                            len(manifest.file_refs),
                        ],
                    )
                con.execute(
                    """
                    INSERT INTO dataset_manifests (dataset_version_id, manifest_digest, manifest_json)
                    VALUES (?, ?, ?)
                    """,
                    [dataset_version_id, manifest.manifest_digest, raw_json],
                )
                if parent_dataset_version_id:
                    con.execute(
                        "UPDATE dataset_versions SET superseded_by_version_id = ? WHERE dataset_version_id = ?",
                        [dataset_version_id, parent_dataset_version_id],
                    )
                con.commit()
                return self._get_record_unlocked(con, dataset_version_id)
            except Exception:
                con.rollback()
                raise
            finally:
                con.close()

    def invalidate_version(self, dataset_version_id: str, reason: str) -> DatasetVersionRecord:
        """模块 A: 失效保留全部原始内容与审计记录，严禁物理删除。"""
        if not reason.strip():
            raise DataContractError("PHASE 2.7: 失效原因不得为空")
        with self._file_lock():
            con = self._connect()
            try:
                con.execute("BEGIN IMMEDIATE")
                row = con.execute(
                    "SELECT status FROM dataset_versions WHERE dataset_version_id = ?",
                    [dataset_version_id],
                ).fetchone()
                if row is None:
                    raise DataContractError(f"PHASE 2.7: 不存在的数据集版本 {dataset_version_id!r}")
                con.execute(
                    "UPDATE dataset_versions SET status = ?, invalidation_reason = ? WHERE dataset_version_id = ?",
                    [DatasetLifecycleStatus.INVALIDATED.value, reason.strip(), dataset_version_id],
                )
                con.commit()
                return self._get_record_unlocked(con, dataset_version_id)
            except Exception:
                con.rollback()
                raise
            finally:
                con.close()

    def _get_record_unlocked(self, con: sqlite3.Connection, dataset_version_id: str) -> DatasetVersionRecord:
        row = con.execute(
            """
            SELECT dataset_version_id, dataset_name, dataset_schema_version, dataset_purpose,
                   data_qualification, status, created_at, created_by, research_as_of, data_cutoff,
                   window_start, window_end, data_zone, query_mode, asset_universe_version_id,
                   source_identity, manifest_digest, algorithm_version, assumption_version,
                   quality_policy_digest, quality_report_ids_json, parent_dataset_version_id,
                   superseded_by_version_id, invalidation_reason, record_count, file_count
            FROM dataset_versions WHERE dataset_version_id = ?
            """,
            [dataset_version_id],
        ).fetchone()
        if row is None:
            raise DataContractError(f"PHASE 2.7: 数据集版本不存在: {dataset_version_id!r}")
        return self._row_to_record(row)

    def get_version(self, dataset_version_id: str) -> DatasetVersionRecord:
        con = self._connect()
        try:
            return self._get_record_unlocked(con, dataset_version_id)
        finally:
            con.close()

    def list_versions(
        self,
        *,
        data_zone: DataZone | None = None,
        status: DatasetLifecycleStatus | None = None,
    ) -> list[DatasetVersionRecord]:
        clauses: list[str] = []
        params: list[Any] = []
        if data_zone is not None:
            clauses.append("data_zone = ?")
            params.append(data_zone.value)
        if status is not None:
            clauses.append("status = ?")
            params.append(status.value)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        con = self._connect()
        try:
            rows = con.execute(
                f"""
                SELECT dataset_version_id, dataset_name, dataset_schema_version, dataset_purpose,
                       data_qualification, status, created_at, created_by, research_as_of, data_cutoff,
                       window_start, window_end, data_zone, query_mode, asset_universe_version_id,
                       source_identity, manifest_digest, algorithm_version, assumption_version,
                       quality_policy_digest, quality_report_ids_json, parent_dataset_version_id,
                       superseded_by_version_id, invalidation_reason, record_count, file_count
                FROM dataset_versions {where} ORDER BY created_at DESC, dataset_version_id ASC
                """,
                params,
            ).fetchall()
            return [self._row_to_record(r) for r in rows]
        finally:
            con.close()

    def load_verified_manifest(
        self,
        dataset_version_id: str,
        *,
        verify_files: bool = True,
        allow_invalidated: bool = False,
        verify_quality_store: Any | None = None,
    ) -> tuple[DatasetVersionRecord, DatasetManifest]:
        """模块 J: 加载并校验 FROZEN Manifest 摘要与全部引用 Parquet 文件完整性。"""
        con = self._connect()
        try:
            rec = self._get_record_unlocked(con, dataset_version_id)
            if rec.status == DatasetLifecycleStatus.INVALIDATED and not allow_invalidated:
                raise DataContractError(
                    f"DSV-09: 数据集版本 {dataset_version_id!r} 已失效 ({rec.invalidation_reason})，禁止正式研究读取"
                )
            if rec.status != DatasetLifecycleStatus.FROZEN and not (
                allow_invalidated and rec.status == DatasetLifecycleStatus.INVALIDATED
            ):
                raise DataContractError(
                    f"DSV-09: 数据集版本 {dataset_version_id!r} 状态为 {rec.status.value}，仅允许读取 FROZEN 版本"
                )
            mrow = con.execute(
                "SELECT manifest_digest, manifest_json FROM dataset_manifests WHERE dataset_version_id = ?",
                [dataset_version_id],
            ).fetchone()
            if mrow is None:
                raise DataContractError(f"DSV-12: 数据集版本 {dataset_version_id!r} 缺失 Manifest 记录")
            stored_digest, raw_json = mrow[0], mrow[1]
            if not stored_digest or stored_digest != rec.manifest_digest:
                raise DataConflictError(
                    f"DSV-12: 数据集版本 {dataset_version_id!r} Manifest 元数据摘要不一致"
                )
            recomputed_raw_digest = sha256_hex(raw_json.encode("utf-8"))
            if recomputed_raw_digest != stored_digest:
                raise DataConflictError(
                    f"DSV-12: 数据集版本 {dataset_version_id!r} Manifest 原文已被篡改"
                )
            manifest = _manifest_from_json(raw_json)
            if manifest.manifest_digest != stored_digest:
                raise DataConflictError(
                    f"DSV-12: 数据集版本 {dataset_version_id!r} Manifest 内容重算摘要不一致"
                )
            if manifest.data_zone != rec.data_zone:
                raise DataConflictError(
                    f"DSV-R2-05: 数据集版本 {dataset_version_id!r} 元数据区域 ({rec.data_zone.value!r}) "
                    f"与 Manifest 声明区域 ({manifest.data_zone.value!r}) 冲突"
                )
        finally:
            con.close()

        if verify_files:
            for fref in manifest.file_refs:
                fp = Path(fref.file_path)
                if not fp.is_file():
                    raise DataContractError(f"DSV-11: 冻结数据集引用文件缺失: {fref.file_path}")
                actual_sha = file_sha256_hex(str(fp))
                if actual_sha != fref.file_sha256:
                    raise DataConflictError(
                        f"DSV-11: 冻结数据集引用文件已被篡改: {fref.file_path} "
                        f"({actual_sha[:12]} != {fref.file_sha256[:12]})"
                    )
        if verify_quality_store is not None:
            for qb in manifest.quality_bindings:
                persisted = verify_quality_store.get_report(qb.report_id)
                if persisted is None:
                    raise DataContractError(f"DSV-R1-17: 绑定的质量报告已丢失: {qb.report_id!r}")
                if persisted.report_content_digest != qb.report_content_digest:
                    raise DataConflictError(
                        f"DSV-R1-17: 绑定的质量报告 {qb.report_id!r} 摘要已被修改 "
                        f"({persisted.report_content_digest[:12]} != {qb.report_content_digest[:12]})"
                    )
        return rec, manifest
