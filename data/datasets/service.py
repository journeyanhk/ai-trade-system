"""PHASE 2.7 正式数据集冻结/查询服务与面向 PHASE 3 的受控只读研究视图。"""

from __future__ import annotations

import copy
import json
import threading
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Mapping, Sequence

from core.security import ActorRole, DataZone, SecurityViolationError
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
        specs: Sequence[DatasetSeriesSpec],
    ) -> QualityReportBinding:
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
        return QualityReportBinding(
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
        )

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
        allow_sealed_holdout_fixture: bool = False,
    ) -> DatasetVersionRecord:
        """模块 B/D/E/J: 在单机锁与一致读取边界下原子冻结数据集版本（严禁半完成状态暴露）。"""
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

        if data_zone == DataZone.SEALED_HOLDOUT and not allow_sealed_holdout_fixture:
            raise SecurityViolationError("PHASE 2.7: 正式生产封存区数据集冻结默认关闭")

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

        # 检查是否已存在同版本 ID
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

                # 在市场 store 内部锁边界下读取一致的原生与派生视图，防止冻结期间并发半批写入污染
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
                            p = Path(fp)
                            if not p.is_file():
                                raise DataContractError(f"DSV-11: 冻结引用的已提交文件缺失: {fp}")
                            if fp not in file_ref_map:
                                file_ref_map[fp] = ManifestFileRef(
                                    file_path=fp,
                                    file_sha256=file_sha256_hex(fp),
                                )
                        for r in rows:
                            subtype = str(r.get("rate_kind") or "").strip().upper() if dt_name == "funding_rate" else ""
                            vnum = parse_data_version_num(str(r.get("data_version") or "v1"))
                            av_t = r.get("available_time")
                            rx_t = r.get("received_time")
                            sp_t = r.get("source_publish_time")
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
                                    revision_id=str(r["revision_id"]),
                                    content_hash=str(r["content_hash"]),
                                    available_time=av_t,
                                    received_time=rx_t,
                                    source_publish_time=sp_t,
                                    is_final=bool(r["is_final"]),
                                    origin_type=DatasetOriginType.EXCHANGE_NATIVE,
                                    source_identity=str(r.get("source") or source_identity),
                                    file_path=committed_files[0] if committed_files else None,
                                    payload_json=_serialize_payload(r),
                                )
                            )
                    else:
                        if self.derived_store is None:
                            raise DataContractError("PHASE 2.7: 未配置 derived_store，无法冻结派生行情")
                        skey = derived_key_map.get((ex, mt, sym, tf))
                        if not skey:
                            raise DataContractError(
                                f"PHASE 2.7: 缺少派生序列 ({ex},{mt},{sym},{tf}) 的 series_key 绑定"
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
                            visible_lins = lin_by_key.get((t_open, vnum), [])
                            chosen_lin = visible_lins[-1] if visible_lins else (lin_dict or {})
                            comp_revs = tuple(
                                {
                                    "source_revision_ids": list(chosen_lin.get("source_revision_ids", ())),
                                    "source_content_hashes": list(chosen_lin.get("source_content_hashes", ())),
                                    "source_digest": chosen_lin.get("source_digest"),
                                }
                            )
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
                                    payload_json=_serialize_payload(rec_dict),
                                )
                            )

                q_bindings = tuple(
                    self._validate_quality_binding(
                        report_id=rid,
                        window_start=ws,
                        window_end=we,
                        specs=series_specs,
                    )
                    for rid in quality_report_ids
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
        request_time: datetime,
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
        # 无论允许或拒绝，都先执行独立短事务持久化审计；失败时 Fail-Closed 不暴露任何数据
        self.holdout_auditor.record_access(
            actor_identity=actor_identity,
            actor_role=actor_role,
            request_time=request_time,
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
        """模块 C: 严格按冻结版本 Manifest 与历史决策时间查询（禁止回退 latest）。"""
        dt = require_utc(decision_time, "decision_time")
        rec = self.version_store.get_version(dataset_version_id)
        self._authorize_and_audit(
            rec=rec,
            actor_role=actor_role,
            actor_identity=actor_identity,
            purpose=purpose,
            request_time=dt,
            approval_id=approval_id,
            correlation_id=correlation_id,
        )
        _, manifest = self.version_store.load_verified_manifest(
            dataset_version_id,
            verify_files=verify_files,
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
            cand_rank = (
                entry.data_version_num,
                entry.available_time,
                entry.received_time or entry.available_time,
            )
            if prev is None:
                chosen[k] = entry
            else:
                prev_rank = (
                    prev.data_version_num,
                    prev.available_time,
                    prev.received_time or prev.available_time,
                )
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
            if entry.origin_type == DatasetOriginType.DERIVED_AGGREGATION:
                row["lineage_event_id"] = entry.lineage_event_id
                row["aggregation_algorithm_version"] = entry.aggregation_algorithm_version
                row["component_revisions"] = copy.deepcopy(list(entry.component_revisions))
            out.append(row)
        return out


class ReadOnlyResearchDataView:
    """模块 K: 面向 PHASE 3 AI 研究角色的严格只读数据视图（绑定固定身份，无写/SQL/切角色/封存能力）。"""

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
                request_time=datetime.now(timezone.utc),
            )
        return {
            "dataset_version_id": rec.dataset_version_id,
            "dataset_name": rec.dataset_name,
            "status": rec.status.value,
            "data_qualification": rec.data_qualification.value,
            "data_zone": rec.data_zone.value,
            "query_mode": rec.query_mode,
            "manifest_digest": rec.manifest_digest,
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
        return self._service.query_dataset_as_of(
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
        )

    def query_universe_as_of(
        self,
        *,
        asset_universe_version_id: str,
        as_of_time: datetime,
        decision_time: datetime | None = None,
    ) -> list[AssetUniverseEntry]:
        if self._service.universe_registry is None:
            raise DataContractError("PHASE 2.7: 未配置 universe_registry")
        return self._service.universe_registry.query_universe_as_of(
            asset_universe_version_id=asset_universe_version_id,
            as_of_time=as_of_time,
            decision_time=decision_time,
        )
