"""PHASE 2.7 正式数据集冻结/查询服务与面向 PHASE 3 的受控只读研究视图（R1 整改版）。"""

from __future__ import annotations

import copy
import json
import threading
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Mapping, Sequence

import duckdb

from core.security import ActorRole, DataZone, SecurityViolationError
from data.aggregation.store import make_derived_series_key
from data.contracts import DataConflictError, DataContractError, parse_data_version_num
from data.datasets.audit import HoldoutAccessAuditor
from data.datasets.models import (
    DATASET_SCHEMA_VERSION,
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
)
from data.datasets.store import DatasetVersionStore
from data.datasets.universe import AssetUniverseEntry, AssetUniverseRegistry
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode

_FREEZE_ALLOWED_ROLES = frozenset({ActorRole.SYSTEM_CORE, ActorRole.HUMAN_ADMIN})
_HOLDOUT_RAW_ALLOWED_ROLES = frozenset({ActorRole.SYSTEM_CORE, ActorRole.HUMAN_ADMIN, ActorRole.VALIDATION_RUNNER})
_DISALLOWED_DIAGNOSTIC_QUERY_MODES = frozenset({"OFFLINE_REALTIME_DIAGNOSTIC"})
_DISALLOWED_DIAGNOSTIC_ZONES = frozenset({"UNVERIFIED_DIAGNOSTIC"})


def _serialize_payload(row: Mapping[str, Any]) -> str:
    return canonical_json_bytes(dict(row)).decode("utf-8")


def _deserialize_payload(raw_json: str) -> dict[str, Any]:
    def _dec(obj: Any) -> Any:
        if isinstance(obj, list):
            return [_dec(x) for x in obj]
        if isinstance(obj, dict):
            if len(obj) == 1 and "__decimal__" in obj:
                return Decimal(str(obj["__decimal__"]))
            if len(obj) == 1 and "__utc__" in obj:
                return datetime.fromisoformat(str(obj["__utc__"])).astimezone(timezone.utc)
            return {k: _dec(v) for k, v in obj.items()}
        return obj

    return _dec(json.loads(raw_json))


def _map_revision_to_parquet_files(committed_files: Sequence[str]) -> tuple[dict[tuple[str, str], str], dict[str, str]]:
    """R2-P1-01: 通过 DuckDB filename=true 建立 (revision_id, received_time) 与 revision_id -> 实际 Parquet 文件映射。"""
    if not committed_files:
        return {}, {}
    con = duckdb.connect()
    try:
        rel = con.execute(
            "SELECT DISTINCT revision_id, received_time, filename FROM read_parquet(?, filename=true)",
            [list(committed_files)],
        )
        by_obs: dict[tuple[str, str], str] = {}
        by_rev: dict[str, str] = {}
        for rev_id, rx_t, fname in rel.fetchall():
            r_str = str(rev_id)
            f_str = str(fname)
            if isinstance(rx_t, datetime):
                rx_key = rx_t.astimezone(timezone.utc).isoformat(timespec="microseconds")
            else:
                rx_key = str(rx_t or "")
            by_obs[(r_str, rx_key)] = f_str
            by_rev.setdefault(r_str, f_str)
        return by_obs, by_rev
    finally:
        con.close()


class DatasetService:
    """统一数据集冻结、完整性校验、受控 PIT 查询与封存审计协调服务。"""

    def __init__(
        self,
        *,
        version_store: DatasetVersionStore,
        market_store: DuckDBParquetStore,
        derived_store: Any | None = None,
        quality_store: Any | None = None,
        universe_registry: AssetUniverseRegistry | None = None,
        holdout_auditor: HoldoutAccessAuditor | None = None,
    ) -> None:
        self.version_store = version_store
        self.market_store = market_store
        self.derived_store = derived_store
        self.quality_store = quality_store
        self.universe_registry = universe_registry
        self.holdout_auditor = holdout_auditor
        self._freeze_lock = threading.RLock()

    def _validate_quality_binding(
        self,
        *,
        report_id: str,
        window_start: datetime,
        window_end: datetime,
        eff_cutoff: datetime,
        query_mode: PITQueryMode,
        data_zone: DataZone,
        data_qualification: DataQualification,
        specs: Sequence[DatasetSeriesSpec],
    ) -> tuple[QualityReportBinding, Any]:
        """P27-P0-04: 严格核验质量报告市场身份、窗口、查询模式、可信区域及知识截止。"""
        if self.quality_store is None:
            raise DataContractError("PHASE 2.7: 未配置 quality_store，无法校验质量报告绑定")
        rep = self.quality_store.get_report(report_id)
        if rep is None:
            raise DataContractError(f"DSV-16: 引用的质量报告不存在: {report_id!r}")
        matching = [
            s
            for s in specs
            if s.exchange.strip().lower() == rep.exchange.strip().lower()
            and s.market_type.strip().lower() == rep.market_type.strip().lower()
            and s.symbol.strip().upper() == rep.symbol.strip().upper()
            and s.data_type.strip().lower() == rep.data_type.strip().lower()
            and s.timeframe.strip() == rep.timeframe.strip()
        ]
        if not matching:
            raise DataContractError(
                f"DSV-16: 质量报告 {report_id!r} ({rep.exchange},{rep.market_type},{rep.symbol},{rep.data_type},{rep.timeframe}) "
                "与冻结数据集序列范围不匹配"
            )
        if rep.window_start > window_start or rep.window_end < window_end:
            raise DataContractError(
                f"DSV-16: 质量报告 {report_id!r} 时间窗口 [{rep.window_start.isoformat()}, {rep.window_end.isoformat()}) "
                f"未完整覆盖数据集窗口 [{window_start.isoformat()}, {window_end.isoformat()})"
            )
        # R2-P0-03 / DSV-R2-11: VERIFIED_PIT 严禁接受缺失来源/模式/知识截止的手工报告
        if data_qualification == DataQualification.VERIFIED_PIT:
            if rep.query_mode is None or rep.trusted_data_zone is None or rep.effective_cutoff is None:
                raise DataContractError(
                    f"DSV-R2-11: VERIFIED_PIT 质量报告 {report_id!r} 缺少必需来源字段 "
                    "(query_mode / trusted_data_zone / effective_cutoff)"
                )
        # P27-P0-04 / DSV-R1-15: 禁止离线手工诊断报告或错误来源/区域冒充正式证明
        if rep.query_mode in _DISALLOWED_DIAGNOSTIC_QUERY_MODES or (
            rep.query_mode is not None and rep.query_mode != query_mode.value
        ):
            raise DataContractError(
                f"DSV-R1-15: 质量报告 {report_id!r} query_mode={rep.query_mode!r} 与冻结模式 {query_mode.value!r} 不一致"
            )
        if rep.trusted_data_zone in _DISALLOWED_DIAGNOSTIC_ZONES or (
            rep.trusted_data_zone is not None and rep.trusted_data_zone != data_zone.value
        ):
            raise DataContractError(
                f"DSV-R1-15: 质量报告 {report_id!r} trusted_data_zone={rep.trusted_data_zone!r} 与冻结区域 {data_zone.value!r} 不一致"
            )
        # P27-P0-04 / DSV-R1-14: 评估知识截止不得晚于冻结截止
        if rep.effective_cutoff is not None and rep.effective_cutoff > eff_cutoff:
            raise DataContractError(
                f"DSV-R1-14: 质量报告 {report_id!r} 知识截止 {rep.effective_cutoff.isoformat()} "
                f"晚于冻结截止 {eff_cutoff.isoformat()}，拒绝绑定未来评估输入"
            )
        return (
            QualityReportBinding(
                report_id=rep.report_id,
                report_content_digest=rep.report_content_digest,
                detector_version=rep.detector_version,
                threshold_policy_digest=rep.threshold_policy_digest,
                quality_status=rep.status.value,
                coverage_status=rep.coverage_status,
                coverage_verified=bool(rep.coverage_verified),
                exchange=rep.exchange,
                market_type=rep.market_type,
                symbol=rep.symbol,
                data_type=rep.data_type,
                timeframe=rep.timeframe,
                window_start=rep.window_start,
                window_end=rep.window_end,
                completeness_ratio=rep.completeness_ratio,
                missing_slots=rep.missing_slots,
                critical_count=rep.critical_count,
                warning_count=rep.warning_count,
                query_mode=rep.query_mode,
                trusted_data_zone=rep.trusted_data_zone,
                effective_cutoff=rep.effective_cutoff,
            ),
            rep,
        )

    def _validate_and_resolve_derived_key(
        self,
        *,
        spec: DatasetSeriesSpec,
        query_mode: PITQueryMode,
        data_zone: DataZone,
        supplied_key: str | None,
    ) -> str:
        """P27-P0-01 / DSV-R1-03/04: 严禁信任外部传入的 derived_series_keys，必须重算校验完整身份。"""
        if not spec.source_timeframe or not spec.aggregation_algorithm_version:
            raise DataContractError(
                f"DSV-R1-04: 派生序列 ({spec.exchange},{spec.market_type},{spec.symbol},{spec.timeframe}) "
                "必须显式提供 source_timeframe 与 aggregation_algorithm_version"
            )
        if query_mode == PITQueryMode.OBSERVED_AS_OF:
            basis = "OBSERVED_LIVE"
        elif query_mode == PITQueryMode.MARKET_AS_OF:
            basis = "EXCHANGE_HISTORY_RECONSTRUCTED"
        else:
            raise DataContractError(f"DSV-R1-04: 派生序列不支持的 query_mode: {query_mode.value!r}")

        expected_key = make_derived_series_key(
            exchange=spec.exchange.strip().lower(),
            market_type=spec.market_type.strip().lower(),
            symbol=spec.symbol.strip().upper(),
            data_type=spec.data_type.strip().lower(),
            source_timeframe=spec.source_timeframe.strip(),
            target_timeframe=spec.timeframe.strip(),
            availability_basis=basis,
            trusted_data_zone=data_zone.value,
            algorithm_version=spec.aggregation_algorithm_version.strip(),
        )
        if supplied_key is not None and supplied_key != expected_key:
            raise DataContractError(
                f"DSV-R1-03: 外部传入派生 series_key={supplied_key!r} 与声明序列预期键 {expected_key!r} 不一致，拒绝冒充"
            )
        return expected_key

    def _capture_source_watermarks(
        self,
        specs: Sequence[DatasetSeriesSpec],
        derived_key_map: Mapping[tuple[str, str, str, str], str],
        query_mode: PITQueryMode,
        data_zone: DataZone,
    ) -> dict[str, Any]:
        """R2-P0-02: 同时捕获原生已提交文件水位与派生业务修订/血缘水位。"""
        watermarks: dict[str, Any] = {}
        for spec in specs:
            ex = spec.exchange.strip().lower()
            mt = spec.market_type.strip().lower()
            sym = spec.symbol.strip().upper()
            dt_name = spec.data_type.strip().lower()
            tf = spec.timeframe.strip()
            if spec.origin_type == DatasetOriginType.EXCHANGE_NATIVE:
                pkey = self.market_store.resource_key(ex, mt, sym, dt_name, tf)
                watermarks[f"native:{pkey}"] = tuple(sorted(self.market_store.index_store.list_committed_files(pkey)))
            elif self.derived_store is not None and query_mode != PITQueryMode.EXPLORATORY_ESTIMATED:
                supplied_skey = derived_key_map.get((ex, mt, sym, tf))
                skey = self._validate_and_resolve_derived_key(
                    spec=spec,
                    query_mode=query_mode,
                    data_zone=data_zone,
                    supplied_key=supplied_skey,
                )
                revs = self.derived_store.query_revision_audit(series_key=skey)
                lins = self.derived_store.query_lineage_audit(series_key=skey)
                max_ver = max((parse_data_version_num(str(r[0].get("data_version") or "v1")) for r in revs), default=0)
                last_lin = lins[-1]["lineage_version_id"] if lins else ""
                watermarks[f"derived:{skey}"] = (len(revs), max_ver, len(lins), last_lin)
        return watermarks

    def freeze_dataset(
        self,
        *,
        dataset_version_id: str,
        dataset_name: str,
        dataset_purpose: str,
        data_qualification: DataQualification,
        data_zone: DataZone,
        query_mode: PITQueryMode,
        research_as_of: datetime,
        data_cutoff: datetime,
        window_start: datetime,
        window_end: datetime,
        series_specs: Sequence[DatasetSeriesSpec],
        actor_role: ActorRole,
        actor_identity: str,
        source_identity: str = "aitradersys_market_store",
        algorithm_version: str = "dataset_v2.7",
        assumption_version: str = "default_v1",
        asset_universe_version_id: str | None = None,
        quality_report_ids: Sequence[str] = (),
        derived_series_keys: Mapping[tuple[str, str, str, str], str] | None = None,
        latency_model: ExploratoryLatencyModel | None = None,
        parent_dataset_version_id: str | None = None,
        created_at: datetime | None = None,
    ) -> DatasetVersionRecord:
        """正式生产冻结入口（无封存测试开关；Sealed Holdout 默认永久关闭）。"""
        if data_zone == DataZone.SEALED_HOLDOUT:
            raise SecurityViolationError("DSV-R1-09: 正式生产 freeze_dataset() 禁止冻结 Sealed Holdout 数据集")
        return self._freeze_internal(
            dataset_version_id=dataset_version_id,
            dataset_name=dataset_name,
            dataset_purpose=dataset_purpose,
            data_qualification=data_qualification,
            data_zone=data_zone,
            query_mode=query_mode,
            research_as_of=research_as_of,
            data_cutoff=data_cutoff,
            window_start=window_start,
            window_end=window_end,
            series_specs=series_specs,
            actor_role=actor_role,
            actor_identity=actor_identity,
            source_identity=source_identity,
            algorithm_version=algorithm_version,
            assumption_version=assumption_version,
            asset_universe_version_id=asset_universe_version_id,
            quality_report_ids=quality_report_ids,
            derived_series_keys=derived_series_keys,
            latency_model=latency_model,
            parent_dataset_version_id=parent_dataset_version_id,
            created_at=created_at,
        )

    def _freeze_internal(
        self,
        *,
        dataset_version_id: str,
        dataset_name: str,
        dataset_purpose: str,
        data_qualification: DataQualification,
        data_zone: DataZone,
        query_mode: PITQueryMode,
        research_as_of: datetime,
        data_cutoff: datetime,
        window_start: datetime,
        window_end: datetime,
        series_specs: Sequence[DatasetSeriesSpec],
        actor_role: ActorRole,
        actor_identity: str,
        source_identity: str,
        algorithm_version: str,
        assumption_version: str,
        asset_universe_version_id: str | None,
        quality_report_ids: Sequence[str],
        derived_series_keys: Mapping[tuple[str, str, str, str], str] | None,
        latency_model: ExploratoryLatencyModel | None,
        parent_dataset_version_id: str | None,
        created_at: datetime | None,
    ) -> DatasetVersionRecord:
        if actor_role not in _FREEZE_ALLOWED_ROLES:
            raise SecurityViolationError(
                f"DSV-31: 角色 {actor_role.value} 无权创建或冻结正式数据集版本"
            )
        ra = require_utc(research_as_of, "research_as_of")
        dc = require_utc(data_cutoff, "data_cutoff")
        ws = require_utc(window_start, "window_start")
        we = require_utc(window_end, "window_end")
        eff_cutoff = min(ra, dc)
        now_utc = require_utc(created_at, "created_at") if created_at is not None else datetime.now(timezone.utc)

        # 模块 I: 探索性估算延迟严格隔离，不得升级为 VERIFIED_PIT
        if query_mode == PITQueryMode.EXPLORATORY_ESTIMATED:
            if latency_model is None:
                raise DataContractError("DSV-27: EXPLORATORY_ESTIMATED 必须提供明确 ExploratoryLatencyModel，严禁隐式回退")
            if data_qualification == DataQualification.VERIFIED_PIT:
                raise DataContractError("DSV-26: 探索性估算数据集禁止标记为 VERIFIED_PIT")
        if latency_model is not None and data_qualification == DataQualification.VERIFIED_PIT:
            raise DataContractError("DSV-26: 携带延迟假设模型的数据集禁止标记为 VERIFIED_PIT")
        if not series_specs:
            raise DataContractError("PHASE 2.7: series_specs 不得为空")

        # P27-P1-02 / DSV-R1-20: 验证 asset_universe_version_id 真实存在并绑定规范化摘要
        uni_digest: str | None = None
        uni_rule_ver: str | None = None
        if asset_universe_version_id is not None:
            if self.universe_registry is None:
                raise DataContractError("DSV-R1-20: 未配置 universe_registry，无法校验资产池绑定")
            uni_digest, uni_rule_ver = self.universe_registry.verify_version_integrity(asset_universe_version_id)

        existing_list = [v for v in self.version_store.list_versions() if v.dataset_version_id == dataset_version_id]
        already_frozen = bool(existing_list and existing_list[0].status == DatasetLifecycleStatus.FROZEN)

        with self._freeze_lock:
            if not already_frozen:
                self.version_store.create_building_version(
                    dataset_version_id=dataset_version_id,
                    dataset_name=dataset_name,
                    dataset_schema_version=DATASET_SCHEMA_VERSION,
                    dataset_purpose=dataset_purpose,
                    data_qualification=data_qualification,
                    created_at=now_utc,
                    created_by=actor_identity,
                    research_as_of=ra,
                    data_cutoff=dc,
                    window_start=ws,
                    window_end=we,
                    data_zone=data_zone,
                    query_mode=query_mode.value,
                    asset_universe_version_id=asset_universe_version_id,
                    source_identity=source_identity,
                    algorithm_version=algorithm_version,
                    assumption_version=assumption_version,
                    parent_dataset_version_id=parent_dataset_version_id,
                )
            try:
                manifest_records: list[ManifestRecordEntry] = []
                file_ref_map: dict[str, ManifestFileRef] = {}
                derived_key_map = derived_series_keys or {}

                # P27-P0-02: 来源水位校验与有限重试，防止跨来源并发半批写入
                max_attempts = 3
                for attempt in range(max_attempts):
                    manifest_records.clear()
                    file_ref_map.clear()
                    wm_before = self._capture_source_watermarks(series_specs, derived_key_map, query_mode, data_zone)

                    for spec in series_specs:
                        ex = spec.exchange.strip().lower()
                        mt = spec.market_type.strip().lower()
                        sym = spec.symbol.strip().upper()
                        dt_name = spec.data_type.strip().lower()
                        tf = spec.timeframe.strip()

                        if spec.origin_type == DatasetOriginType.EXCHANGE_NATIVE:
                            if query_mode == PITQueryMode.EXPLORATORY_ESTIMATED:
                                raise DataContractError(
                                    "DSV-27: 原生严格 PIT 冻结入口尚未实现 EXPLORATORY_ESTIMATED 估算回放，拒绝降级绕过"
                                )
                            # R4 P0-A / DSV-R2-05: 校验冻结声明区域与市场 Store 实际注册区域一致（隔离封存测试 Fixture）
                            if data_zone != DataZone.SEALED_HOLDOUT:
                                reg_zone = self.market_store.resolve_trusted_zone(
                                    exchange=ex, market_type=mt, symbol=sym, data_type=dt_name, timeframe=tf
                                )
                                # 受控允许：实时 snapshot 资源（如 mark_price snapshot）归档进入 Historical Research 冻结快照；
                                # 严禁反向降级或任意跨区域冲突（如 Historical Research 冒充 Live Observation 或 Sealed Holdout 外泄）
                                allowed_snapshot_archive = (
                                    reg_zone == DataZone.LIVE_OBSERVATION
                                    and data_zone == DataZone.HISTORICAL_RESEARCH
                                    and tf == "snapshot"
                                )
                                if reg_zone != data_zone and not allowed_snapshot_archive:
                                    raise SecurityViolationError(
                                        f"DSV-R2-05: 冻结声明区域 ({data_zone.value!r}) 与市场正式注册区域 ({reg_zone.value!r}) 冲突"
                                    )
                            rows = self.market_store.query_quality_evidence_as_of(
                                exchange=ex,
                                market_type=mt,
                                symbol=sym,
                                data_type=dt_name,
                                timeframe=tf,
                                decision_time=eff_cutoff,
                                research_as_of=ra,
                                data_cutoff=dc,
                                start_time=ws,
                                end_time=we,
                                actor_role=actor_role,
                                query_mode=query_mode,
                            )
                            pkey = self.market_store.resource_key(ex, mt, sym, dt_name, tf)
                            committed_files = self.market_store.index_store.list_committed_files(pkey)
                            for fp in committed_files:
                                if not Path(fp).is_file():
                                    raise DataContractError(f"DSV-11: 冻结引用的已提交文件缺失: {fp}")
                            rev_by_obs, rev_to_file = _map_revision_to_parquet_files(committed_files)
                            referenced_files: set[str] = set()

                            for r in rows:
                                rev_id = str(r["revision_id"])
                                rx_val = r.get("received_time")
                                rx_key = (
                                    rx_val.astimezone(timezone.utc).isoformat(timespec="microseconds")
                                    if isinstance(rx_val, datetime)
                                    else str(rx_val or "")
                                )
                                exact_fp = rev_by_obs.get((rev_id, rx_key))
                                if exact_fp is None:
                                    # 仅当该 revision_id 仅对应唯一文件时允许回退；多文件歧义保守拒绝
                                    cand_files = {
                                        fn for (rid_k, _), fn in rev_by_obs.items() if rid_k == rev_id
                                    }
                                    if len(cand_files) == 1:
                                        exact_fp = next(iter(cand_files))
                                    elif len(cand_files) > 1:
                                        raise DataContractError(
                                            f"R3 P1-B: revision_id={rev_id!r} 对应多个物理文件且缺少唯一 received_time 归属"
                                        )
                                    else:
                                        exact_fp = rev_to_file.get(rev_id)
                                if exact_fp is None:
                                    raise DataContractError(
                                        f"R4 P1-B: 原生冻结记录 revision_id={rev_id!r} 无法归属至任何已提交 Parquet 文件"
                                    )
                                referenced_files.add(exact_fp)
                                subtype = str(r.get("rate_kind") or "").strip().upper() if dt_name == "funding_rate" else ""
                                vnum = parse_data_version_num(str(r.get("data_version") or "v1"))
                                manifest_records.append(
                                    ManifestRecordEntry(
                                        exchange=ex,
                                        market_type=mt,
                                        symbol=sym,
                                        data_type=dt_name,
                                        timeframe=tf,
                                        event_time=r["event_time"],
                                        subtype=subtype,
                                        availability_basis=str(r["availability_basis"]),
                                        data_version_num=vnum,
                                        revision_id=rev_id,
                                        content_hash=str(r["content_hash"]),
                                        available_time=r["available_time"],
                                        received_time=r.get("received_time"),
                                        source_publish_time=r.get("source_publish_time"),
                                        is_final=bool(r["is_final"]),
                                        origin_type=DatasetOriginType.EXCHANGE_NATIVE,
                                        source_identity=str(r.get("source") or source_identity),
                                        file_path=exact_fp,
                                        payload_json=_serialize_payload(r),
                                    )
                                )
                            # P27-P1-01: 仅绑定实际被冻结记录引用的 Parquet 文件，不混入窗口外无关文件
                            for fp in sorted(referenced_files):
                                if fp not in file_ref_map:
                                    file_ref_map[fp] = ManifestFileRef(
                                        file_path=fp,
                                        file_sha256=file_sha256_hex(fp),
                                    )
                        else:
                            if query_mode == PITQueryMode.EXPLORATORY_ESTIMATED:
                                raise DataContractError(
                                    "DSV-27: 派生严格 PIT 冻结入口尚未实现 EXPLORATORY_ESTIMATED 估算回放，拒绝降级绕过"
                                )
                            if self.derived_store is None:
                                raise DataContractError("PHASE 2.7: 未配置 derived_store，无法冻结派生行情")
                            supplied_skey = derived_key_map.get((ex, mt, sym, tf))
                            skey = self._validate_and_resolve_derived_key(
                                spec=spec,
                                query_mode=query_mode,
                                data_zone=data_zone,
                                supplied_key=supplied_skey,
                            )
                            rev_tuples = self.derived_store.query_revision_audit(series_key=skey)
                            lin_events = self.derived_store.query_lineage_audit(series_key=skey)
                            lin_by_key: dict[tuple[datetime, int], list[dict[str, Any]]] = {}
                            for le in lin_events:
                                if le["lineage_available_time"] <= eff_cutoff:
                                    lin_by_key.setdefault((le["target_open"], le["data_version_num"]), []).append(le)
                            for rec_dict, lin_dict, bhash in rev_tuples:
                                t_open = rec_dict["event_time"]
                                if not (ws <= t_open < we):
                                    continue
                                av_t = rec_dict["available_time"]
                                rx_t = rec_dict.get("received_time")
                                if av_t > eff_cutoff:
                                    continue
                                if query_mode == PITQueryMode.OBSERVED_AS_OF and (rx_t is None or rx_t > eff_cutoff):
                                    continue
                                vnum = parse_data_version_num(str(rec_dict.get("data_version") or "v1"))
                                visible_lins = sorted(
                                    lin_by_key.get((t_open, vnum), []),
                                    key=lambda item: (item["lineage_available_time"], item["lineage_recorded_at"]),
                                )
                                lin_history = tuple(
                                    {
                                        "lineage_version_id": str(le.get("lineage_version_id") or ""),
                                        "lineage_available_time": le["lineage_available_time"],
                                        "source_revision_ids": list(le.get("source_revision_ids", ())),
                                        "source_content_hashes": list(le.get("source_content_hashes", ())),
                                        "source_digest": le.get("source_digest"),
                                        "aggregation_algorithm_version": str(
                                            le.get("aggregation_algorithm_version")
                                            or spec.aggregation_algorithm_version
                                            or algorithm_version
                                        ),
                                    }
                                    for le in visible_lins
                                )
                                chosen_lin = visible_lins[-1] if visible_lins else (lin_dict or {})
                                chosen_lin_avail = visible_lins[-1]["lineage_available_time"] if visible_lins else None
                                manifest_records.append(
                                    ManifestRecordEntry(
                                        exchange=ex,
                                        market_type=mt,
                                        symbol=sym,
                                        data_type=dt_name,
                                        timeframe=tf,
                                        event_time=t_open,
                                        subtype="",
                                        availability_basis=str(rec_dict["availability_basis"]),
                                        data_version_num=vnum,
                                        revision_id=str(rec_dict.get("revision_id") or bhash),
                                        content_hash=str(rec_dict.get("content_hash") or bhash),
                                        available_time=av_t,
                                        received_time=rx_t,
                                        source_publish_time=rec_dict.get("source_publish_time"),
                                        is_final=bool(rec_dict.get("is_final", True)),
                                        origin_type=DatasetOriginType.DERIVED_AGGREGATION,
                                        source_identity=source_identity,
                                        source_timeframe=spec.source_timeframe,
                                        aggregation_algorithm_version=str(
                                            chosen_lin.get("aggregation_algorithm_version")
                                            or spec.aggregation_algorithm_version
                                            or algorithm_version
                                        ),
                                        lineage_event_id=str(chosen_lin.get("lineage_version_id") or ""),
                                        lineage_available_time=chosen_lin_avail,
                                        component_revisions=tuple(
                                            [
                                                {
                                                    "source_revision_ids": list(chosen_lin.get("source_revision_ids", ())),
                                                    "source_content_hashes": list(chosen_lin.get("source_content_hashes", ())),
                                                    "source_digest": chosen_lin.get("source_digest"),
                                                }
                                            ]
                                        )
                                        if chosen_lin
                                        else (),
                                        lineage_history=lin_history,
                                        payload_json=_serialize_payload(rec_dict),
                                    )
                                )

                    wm_after = self._capture_source_watermarks(series_specs, derived_key_map, query_mode, data_zone)
                    if wm_after == wm_before:
                        break
                    if attempt == max_attempts - 1:
                        raise DataConflictError("DSV-R1-05: 冻结期间源数据持续并发变更，未能获取一致快照")

                q_bindings_list: list[QualityReportBinding] = []
                for rid in quality_report_ids:
                    q, q_rep = self._validate_quality_binding(
                        report_id=rid,
                        window_start=ws,
                        window_end=we,
                        eff_cutoff=eff_cutoff,
                        query_mode=query_mode,
                        data_zone=data_zone,
                        data_qualification=data_qualification,
                        specs=series_specs,
                    )
                    q_recs = [
                        mr
                        for mr in manifest_records
                        if mr.origin_type == DatasetOriginType.EXCHANGE_NATIVE
                        and mr.exchange == q.exchange.strip().lower()
                        and mr.market_type == q.market_type.strip().lower()
                        and mr.symbol == q.symbol.strip().upper()
                        and mr.data_type == q.data_type.strip().lower()
                        and mr.timeframe == q.timeframe.strip()
                    ]
                    # R4 P0-B: 按查询模式区分可见性截止判断（MARKET_AS_OF 按 source_publish_time，不误拒本地较晚 received_time）
                    if q.effective_cutoff is not None:
                        for mr in q_recs:
                            if query_mode == PITQueryMode.OBSERVED_AS_OF:
                                mr_vis = max(mr.available_time, mr.received_time or mr.available_time)
                                if mr_vis > q.effective_cutoff:
                                    raise DataContractError(
                                        f"DSV-R2-12: 质量报告 {q.report_id!r} 截止时间 {q.effective_cutoff.isoformat()} "
                                        f"早于冻结修订 {mr.revision_id!r} 可见时间 {mr_vis.isoformat()}，不得宣称完整覆盖"
                                    )
                            elif query_mode == PITQueryMode.MARKET_AS_OF:
                                if mr.source_publish_time is not None and mr.source_publish_time > q.effective_cutoff:
                                    raise DataContractError(
                                        f"DSV-R2-12: 质量报告 {q.report_id!r} 截止时间 {q.effective_cutoff.isoformat()} "
                                        f"早于冻结修订 {mr.revision_id!r} source_publish_time {mr.source_publish_time.isoformat()}"
                                    )
                    # R5/R6 P0-B: 复用单次读取的不可变质量报告，使用与 DataQualityMonitor 完全相同的规范化函数独立比对输入证据集合 SHA-256
                    from data.validation.models import compute_quality_input_evidence_digest

                    frozen_ev_digest = compute_quality_input_evidence_digest(
                        [
                            {
                                "event_time": mr.event_time,
                                "subtype": mr.subtype,
                                "data_version_num": mr.data_version_num,
                                "revision_id": mr.revision_id,
                                "content_hash": mr.content_hash,
                                "availability_basis": mr.availability_basis,
                                "available_time": mr.available_time,
                                "received_time": mr.received_time,
                                "source_publish_time": mr.source_publish_time,
                            }
                            for mr in q_recs
                        ],
                        exchange=q.exchange,
                        market_type=q.market_type,
                        symbol=q.symbol,
                        data_type=q.data_type,
                        timeframe=q.timeframe,
                        origin_type="EXCHANGE_NATIVE",
                        query_mode=query_mode.value,
                    )
                    if data_qualification == DataQualification.VERIFIED_PIT:
                        if q_rep is None or not q_rep.input_evidence_digest:
                            raise DataContractError(
                                f"DSV-R5-P0-B: VERIFIED_PIT 质量报告 {q.report_id!r} 缺少独立生成的 input_evidence_digest"
                            )
                        if q_rep.input_evidence_digest != frozen_ev_digest:
                            raise DataContractError(
                                f"DSV-R5-P0-B: 质量报告 {q.report_id!r} 实际评估输入摘要 "
                                f"({q_rep.input_evidence_digest[:12]}) 与冻结输入摘要 ({frozen_ev_digest[:12]}) 不一致"
                            )
                        # R7 P1-03: 严禁将存在 pending_slots 的较早截止报告当作较晚冻结截止的完整覆盖证明
                        if q.effective_cutoff is not None and q.effective_cutoff < eff_cutoff and int(getattr(q_rep, "pending_slots", 0)) > 0:
                            raise DataContractError(
                                f"P1-03: 质量报告 {q.report_id!r} 截止时间 {q.effective_cutoff.isoformat()} "
                                f"早于冻结截止 {eff_cutoff.isoformat()} 且存在 pending_slots={q_rep.pending_slots}，不得充当完整质量覆盖证明"
                            )
                    ev_digest = frozen_ev_digest
                    q_bindings_list.append(
                        QualityReportBinding(
                            report_id=q.report_id,
                            report_content_digest=q.report_content_digest,
                            detector_version=q.detector_version,
                            threshold_policy_digest=q.threshold_policy_digest,
                            quality_status=q.quality_status,
                            coverage_status=q.coverage_status,
                            coverage_verified=q.coverage_verified,
                            exchange=q.exchange,
                            market_type=q.market_type,
                            symbol=q.symbol,
                            data_type=q.data_type,
                            timeframe=q.timeframe,
                            window_start=q.window_start,
                            window_end=q.window_end,
                            completeness_ratio=q.completeness_ratio,
                            missing_slots=q.missing_slots,
                            critical_count=q.critical_count,
                            warning_count=q.warning_count,
                            query_mode=q.query_mode,
                            trusted_data_zone=q.trusted_data_zone,
                            effective_cutoff=q.effective_cutoff,
                            input_evidence_digest=ev_digest,
                        )
                    )
                q_bindings = tuple(q_bindings_list)
                covered_keys = {
                    (q.exchange.strip().lower(), q.market_type.strip().lower(), q.symbol.strip().upper(), q.data_type.strip().lower(), q.timeframe.strip())
                    for q in q_bindings
                }
                # R2-P0-03 / DSV-R2-13: 区分 origin_type，原生报告不得覆盖派生质量资格
                unverified_keys = tuple(
                    sorted(
                        f"{s.origin_type.value}|{s.exchange.strip().lower()}|{s.market_type.strip().lower()}|{s.symbol.strip().upper()}|{s.data_type.strip().lower()}|{s.timeframe.strip()}"
                        for s in series_specs
                        if s.origin_type == DatasetOriginType.DERIVED_AGGREGATION
                        or (s.exchange.strip().lower(), s.market_type.strip().lower(), s.symbol.strip().upper(), s.data_type.strip().lower(), s.timeframe.strip())
                        not in covered_keys
                    )
                )

                manifest = DatasetManifest(
                    dataset_schema_version=DATASET_SCHEMA_VERSION,
                    dataset_name=dataset_name,
                    dataset_purpose=dataset_purpose,
                    data_qualification=data_qualification,
                    data_zone=data_zone,
                    query_mode=query_mode.value,
                    research_as_of=ra,
                    data_cutoff=dc,
                    window_start=ws,
                    window_end=we,
                    asset_universe_version_id=asset_universe_version_id,
                    source_identity=source_identity,
                    algorithm_version=algorithm_version,
                    assumption_version=assumption_version,
                    series_specs=tuple(series_specs),
                    records=tuple(manifest_records),
                    file_refs=tuple(file_ref_map.values()),
                    quality_bindings=q_bindings,
                    latency_model=latency_model,
                    asset_universe_digest=uni_digest,
                    asset_universe_rule_version=uni_rule_ver,
                    unverified_series_keys=unverified_keys,
                )
                return self.version_store.commit_frozen_manifest(
                    dataset_version_id=dataset_version_id,
                    manifest=manifest,
                    created_at=now_utc,
                    created_by=actor_identity,
                    parent_dataset_version_id=parent_dataset_version_id,
                )
            except Exception as exc:
                if not already_frozen:
                    try:
                        self.version_store.mark_failed(dataset_version_id, str(exc))
                    except Exception:
                        pass
                raise

    def _authorize_and_audit(
        self,
        *,
        rec: DatasetVersionRecord,
        actor_role: ActorRole,
        actor_identity: str,
        purpose: str,
        simulated_decision_time: datetime | None,
        approval_id: str | None = None,
        correlation_id: str | None = None,
    ) -> None:
        if rec.data_zone != DataZone.SEALED_HOLDOUT:
            return
        allowed = actor_role in _HOLDOUT_RAW_ALLOWED_ROLES
        decision = "ALLOW" if allowed else "DENY"
        reason = "受控角色授权访问封存数据集" if allowed else f"角色 {actor_role.value} 禁止读取 Sealed Holdout 原始数据"
        if self.holdout_auditor is None:
            raise SecurityViolationError("DSV-25: 缺少独立封存访问审计器，强制拒绝访问 Sealed Holdout")
        # P27-P0-03 / DSV-R1-11: request_time 始终为真实系统 UTC 时间，另行记录 simulated_decision_time
        self.holdout_auditor.record_access(
            actor_identity=actor_identity,
            actor_role=actor_role,
            request_time=datetime.now(timezone.utc),
            simulated_decision_time=simulated_decision_time,
            resource_identity=rec.dataset_version_id,
            purpose=purpose,
            decision=decision,
            reason=reason,
            approval_id=approval_id,
            correlation_id=correlation_id,
        )
        if not allowed:
            raise SecurityViolationError(reason)

    def query_dataset_as_of(
        self,
        *,
        dataset_version_id: str,
        decision_time: datetime,
        actor_role: ActorRole,
        actor_identity: str,
        research_as_of: datetime | None = None,
        data_cutoff: datetime | None = None,
        symbol: str | None = None,
        data_type: str | None = None,
        timeframe: str | None = None,
        origin_type: DatasetOriginType | None = None,
        purpose: str = "research_query",
        approval_id: str | None = None,
        correlation_id: str | None = None,
        verify_files: bool = True,
    ) -> list[dict[str, Any]]:
        """模块 C: 严格按冻结版本 Manifest 与历史决策时间查询（禁止回退 latest，派生血缘按 eff 裁剪）。"""
        dt = require_utc(decision_time, "decision_time")
        rec = self.version_store.get_version(dataset_version_id)
        self._authorize_and_audit(
            rec=rec,
            actor_role=actor_role,
            actor_identity=actor_identity,
            purpose=purpose,
            simulated_decision_time=dt,
            approval_id=approval_id,
            correlation_id=correlation_id,
        )
        _, manifest = self.version_store.load_verified_manifest(
            dataset_version_id,
            verify_files=verify_files,
            verify_quality_store=self.quality_store,
        )
        # R3 P0-B / DSV-R2-14: 冻结数据集存在质量绑定时，未配置 quality_store 严禁静默跳过完整性验证
        if manifest.quality_bindings and self.quality_store is None:
            raise DataContractError(
                f"DSV-R2-14: 冻结数据集 {dataset_version_id!r} 包含质量报告绑定，"
                "但当前服务未配置 quality_store，拒绝跳过质量完整性验证"
            )
        eff = min(dt, manifest.research_as_of, manifest.data_cutoff)
        if research_as_of is not None:
            eff = min(eff, require_utc(research_as_of, "research_as_of"))
        if data_cutoff is not None:
            eff = min(eff, require_utc(data_cutoff, "data_cutoff"))

        sym_filter = symbol.strip().upper() if symbol is not None else None
        dt_filter = data_type.strip().lower() if data_type is not None else None
        tf_filter = timeframe.strip() if timeframe is not None else None

        chosen: dict[tuple[Any, ...], ManifestRecordEntry] = {}
        for entry in manifest.records:
            if sym_filter is not None and entry.symbol != sym_filter:
                continue
            if dt_filter is not None and entry.data_type != dt_filter:
                continue
            if tf_filter is not None and entry.timeframe != tf_filter:
                continue
            if origin_type is not None and entry.origin_type != origin_type:
                continue
            if not entry.is_final:
                continue
            if entry.available_time > eff:
                continue
            if manifest.query_mode == PITQueryMode.OBSERVED_AS_OF.value:
                if entry.received_time is None or entry.received_time > eff:
                    continue
            elif manifest.query_mode == PITQueryMode.MARKET_AS_OF.value:
                if entry.source_publish_time is None or entry.source_publish_time > eff:
                    continue

            k = (
                entry.origin_type.value,
                entry.exchange,
                entry.market_type,
                entry.symbol,
                entry.data_type,
                entry.timeframe,
                entry.event_time,
                entry.subtype,
            )
            prev = chosen.get(k)
            # R2-P1-01: 统一正式 PIT 规则：data_version_num DESC, received_time ASC（更早首次观察优先）
            cand_rx = entry.received_time or entry.available_time
            cand_rank = (entry.data_version_num, -cand_rx.timestamp())
            if prev is None:
                chosen[k] = entry
            else:
                prev_rx = prev.received_time or prev.available_time
                prev_rank = (prev.data_version_num, -prev_rx.timestamp())
                if cand_rank > prev_rank:
                    chosen[k] = entry

        out: list[dict[str, Any]] = []
        for entry in sorted(chosen.values(), key=lambda e: e.sort_key()):
            row = _deserialize_payload(entry.payload_json) if entry.payload_json else {}
            row["dataset_version_id"] = dataset_version_id
            row["manifest_digest"] = manifest.manifest_digest
            row["origin_type"] = entry.origin_type.value
            row["revision_id"] = entry.revision_id
            row["content_hash"] = entry.content_hash
            if entry.file_path is not None:
                row["source_file_path"] = entry.file_path
            if entry.origin_type == DatasetOriginType.DERIVED_AGGREGATION:
                # P27-P0-01: 严格按当前历史有效截止 eff 选择当时可见的最新血缘，严禁回退未来血缘
                if entry.lineage_history:
                    visible_lins = [
                        le for le in entry.lineage_history if le["lineage_available_time"] <= eff
                    ]
                    if not visible_lins:
                        raise DataContractError(
                            f"DSV-R1-02: 派生记录 {entry.event_time.isoformat()}/v{entry.data_version_num} "
                            f"在 cutoff={eff.isoformat()} 下无可见血缘，拒绝回退未来血缘"
                        )
                    sel_lin = sorted(visible_lins, key=lambda x: x["lineage_available_time"])[-1]
                    row["lineage_event_id"] = sel_lin["lineage_version_id"]
                    row["lineage_available_time"] = sel_lin["lineage_available_time"]
                    row["aggregation_algorithm_version"] = sel_lin["aggregation_algorithm_version"]
                    row["component_revisions"] = [
                        {
                            "source_revision_ids": list(sel_lin.get("source_revision_ids", ())),
                            "source_content_hashes": list(sel_lin.get("source_content_hashes", ())),
                            "source_digest": sel_lin.get("source_digest"),
                        }
                    ]
                else:
                    raise DataContractError(
                        f"DSV-R1-02: 派生记录 {entry.event_time.isoformat()}/v{entry.data_version_num} 缺少血缘历史证据"
                    )
            out.append(row)
        return out

    def query_bound_universe_as_of(
        self,
        *,
        dataset_version_id: str,
        as_of_time: datetime,
        decision_time: datetime | None = None,
        actor_role: ActorRole | None = None,
        actor_identity: str | None = None,
    ) -> list[AssetUniverseEntry]:
        """R2-P0-01 / R2-P0-04: 统一封存授权、强制知识截止 <= min(dt, research_as_of, data_cutoff) 并校验条目完整性。"""
        if self.universe_registry is None:
            raise DataContractError("PHASE 2.7: 未配置 universe_registry")
        rec = self.version_store.get_version(dataset_version_id)
        if rec.data_zone == DataZone.SEALED_HOLDOUT:
            if actor_role is None or actor_identity is None:
                raise SecurityViolationError("DSV-R2-03: 封存数据集绑定资产池查询必须提供可信调用身份")
            self._authorize_and_audit(
                rec=rec,
                actor_role=actor_role,
                actor_identity=actor_identity,
                purpose="query_bound_universe_as_of",
                simulated_decision_time=decision_time or as_of_time,
            )
        _, manifest = self.version_store.load_verified_manifest(dataset_version_id, verify_files=False)
        if not manifest.asset_universe_version_id:
            raise DataContractError(f"DSV-R1-21: 数据集 {dataset_version_id!r} 未绑定资产池版本")
        self.universe_registry.verify_version_integrity(
            manifest.asset_universe_version_id,
            expected_digest=manifest.asset_universe_digest,
        )
        at = require_utc(as_of_time, "as_of_time")
        decision = require_utc(decision_time, "decision_time") if decision_time is not None else at
        eff_dt = min(decision, manifest.research_as_of, manifest.data_cutoff)
        return self.universe_registry.query_universe_as_of(
            asset_universe_version_id=manifest.asset_universe_version_id,
            as_of_time=at,
            decision_time=eff_dt,
        )


class ReadOnlyResearchDataView:
    """模块 K: 面向 PHASE 3 AI 研究角色的严格只读数据视图（绑定固定身份，强制 verify_files=True）。"""

    def __init__(
        self,
        *,
        dataset_service: DatasetService,
        actor_identity: str,
        actor_role: ActorRole,
    ) -> None:
        self._service = dataset_service
        self._actor_identity = str(actor_identity)
        self._actor_role = actor_role

    def list_datasets(self) -> list[dict[str, Any]]:
        versions = self._service.version_store.list_versions(status=DatasetLifecycleStatus.FROZEN)
        out: list[dict[str, Any]] = []
        for v in versions:
            if v.data_zone == DataZone.SEALED_HOLDOUT and self._actor_role not in _HOLDOUT_RAW_ALLOWED_ROLES:
                continue
            out.append(
                {
                    "dataset_version_id": v.dataset_version_id,
                    "dataset_name": v.dataset_name,
                    "data_qualification": v.data_qualification.value,
                    "data_zone": v.data_zone.value,
                    "query_mode": v.query_mode,
                    "manifest_digest": v.manifest_digest,
                    "window_start": v.window_start,
                    "window_end": v.window_end,
                    "record_count": v.record_count,
                }
            )
        return out

    def get_dataset_summary(self, dataset_version_id: str) -> dict[str, Any]:
        rec = self._service.version_store.get_version(dataset_version_id)
        if rec.data_zone == DataZone.SEALED_HOLDOUT and self._actor_role not in _HOLDOUT_RAW_ALLOWED_ROLES:
            self._service._authorize_and_audit(
                rec=rec,
                actor_role=self._actor_role,
                actor_identity=self._actor_identity,
                purpose="get_dataset_summary",
                simulated_decision_time=None,
            )
        return {
            "dataset_version_id": rec.dataset_version_id,
            "dataset_name": rec.dataset_name,
            "status": rec.status.value,
            "data_qualification": rec.data_qualification.value,
            "data_zone": rec.data_zone.value,
            "query_mode": rec.query_mode,
            "research_as_of": rec.research_as_of,
            "data_cutoff": rec.data_cutoff,
            "manifest_digest": rec.manifest_digest,
            "asset_universe_version_id": rec.asset_universe_version_id,
            "quality_report_ids": list(rec.quality_report_ids),
            "quality_policy_digest": rec.quality_policy_digest,
            "record_count": rec.record_count,
        }

    def query_dataset_as_of(
        self,
        *,
        dataset_version_id: str,
        decision_time: datetime,
        research_as_of: datetime | None = None,
        data_cutoff: datetime | None = None,
        symbol: str | None = None,
        data_type: str | None = None,
        timeframe: str | None = None,
    ) -> list[dict[str, Any]]:
        # P27-P1-01: 正式只读消费者强制 verify_files=True，不得关闭完整性校验
        rows = self._service.query_dataset_as_of(
            dataset_version_id=dataset_version_id,
            decision_time=decision_time,
            actor_role=self._actor_role,
            actor_identity=self._actor_identity,
            research_as_of=research_as_of,
            data_cutoff=data_cutoff,
            symbol=symbol,
            data_type=data_type,
            timeframe=timeframe,
            purpose="readonly_research_query",
            verify_files=True,
        )
        # R2-P0-01: 普通研究输出不暴露底层物理文件路径
        for r in rows:
            r.pop("source_file_path", None)
        return rows

    def query_bound_universe_as_of(
        self,
        *,
        dataset_version_id: str,
        as_of_time: datetime,
        decision_time: datetime | None = None,
    ) -> list[AssetUniverseEntry]:
        return self._service.query_bound_universe_as_of(
            dataset_version_id=dataset_version_id,
            as_of_time=as_of_time,
            decision_time=decision_time,
            actor_role=self._actor_role,
            actor_identity=self._actor_identity,
        )
