"""PHASE 2.2 连续采集生命周期、未完成缓存隔离与确定性版本管理服务 (P0-02)。"""

from __future__ import annotations

import copy
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb

from core.security import ActorRole, SecurityViolationError
from data.contracts import (
    AvailabilityBasis,
    DataConflictError,
    DataContractError,
    compute_business_hash,
    compute_business_signature,
    is_legacy_funding_signature,
    validate_market_row,
)
from data.storage.duckdb_store import DuckDBParquetStore
from data.storage.index_store import compute_market_event_key, compute_observation_id

_UNFINALIZED_CACHE_ROLES: set[ActorRole] = {
    ActorRole.SYSTEM_CORE,
    ActorRole.RISK_ENGINE,
    ActorRole.EXECUTION_BOT,
    ActorRole.HUMAN_ADMIN,
}


class MarketIngestionService:
    """管理未完成行情监控缓存与正式已完成行情的确定性修订版本分配。"""

    def __init__(self, store: DuckDBParquetStore) -> None:
        self.store = store
        # 独立未完成 K 线监控缓存（不占用正式已完成版本号）
        self._unfinalized_cache: dict[tuple[Any, ...], dict[str, Any]] = {}

    def get_unfinalized_snapshot(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        timeframe: str,
        event_time: datetime,
        actor_role: ActorRole,
    ) -> dict[str, Any] | None:
        if actor_role not in _UNFINALIZED_CACHE_ROLES:
            raise SecurityViolationError(
                f"角色 {actor_role.value} 禁止读取未完成 K 线监控缓存"
            )
        key = (exchange, market_type.strip().lower(), symbol.upper(), timeframe, event_time.astimezone(timezone.utc))
        cached = self._unfinalized_cache.get(key)
        return copy.deepcopy(cached) if cached is not None else None

    def _load_existing_versions(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
    ) -> dict[tuple[Any, ...], list[tuple[int, tuple[Any, ...], str, datetime]]]:
        """返回 (event_time, subtype) -> [(data_version_num, biz_sig, availability_basis, first_rx), ...]（按版本升序）。"""
        base_dir = self.store.parquet_root / exchange / market_type / symbol / data_type / timeframe
        if not base_dir.exists() or not list(base_dir.glob("*/part_*.parquet")):
            return {}
        glob_pattern = str(base_dir / "*" / "part_*.parquet")
        con = duckdb.connect(str(self.store.duckdb_path))
        try:
            con.execute("SET TimeZone='UTC'")
            cols_info = con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [glob_pattern]).fetchall()
            col_names = {r[0] for r in cols_info}
            subtype_expr = "rate_kind" if "rate_kind" in col_names else "''"
            extra_cols = []
            if data_type == "ohlcv":
                extra_cols = ["open", "high", "low", "close", "volume", "quote_volume", "trade_count", "is_final"]
            elif data_type == "funding_rate":
                extra_cols = ["funding_rate", "rate_kind", "is_final"]
            elif data_type == "spread":
                extra_cols = ["bid_price", "ask_price", "is_final"]
            extra_sql = ", ".join(extra_cols)
            rows = con.execute(
                f"""
                SELECT event_time, {subtype_expr} AS _sub, data_version_num, availability_basis,
                       MIN(received_time) AS first_rx, {extra_sql}
                FROM read_parquet(?)
                GROUP BY event_time, _sub, data_version_num, availability_basis, {extra_sql}
                ORDER BY data_version_num ASC, first_rx ASC
                """,
                [glob_pattern],
            ).fetchall()
            out: dict[tuple[Any, ...], list[tuple[int, tuple[Any, ...], str, datetime]]] = {}
            for r in rows:
                ev_t = r[0].astimezone(timezone.utc) if r[0].tzinfo else r[0].replace(tzinfo=timezone.utc)
                sub = r[1] or ""
                vnum = int(r[2])
                basis = str(r[3])
                first_rx = r[4].astimezone(timezone.utc) if r[4].tzinfo else r[4].replace(tzinfo=timezone.utc)
                biz_sig = tuple(r[5:])
                out.setdefault((ev_t, sub), []).append((vnum, biz_sig, basis, first_rx))
            return out
        finally:
            con.close()

    @staticmethod
    def _business_signature(data_type: str, rec: dict[str, Any]) -> tuple[Any, ...]:
        return compute_business_signature(data_type, rec)

    def ingest_records(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
        records: list[dict[str, Any]],
    ) -> dict[str, Any]:
        """连续采集写入：未完成入监控缓存，已完成按当前最新有效状态分配确定性版本并保护观察证据。"""
        unfinalized_updated = 0
        final_candidates: list[dict[str, Any]] = []

        norm_mtype = market_type.strip().lower()
        norm_sym = symbol.upper()
        for raw in records:
            rec = validate_market_row(data_type, raw)
            if (
                rec["exchange"] != exchange
                or rec["market_type"] != norm_mtype
                or rec["symbol"] != norm_sym
                or rec["data_type"] != data_type
                or rec["timeframe"] != timeframe
            ):
                raise DataContractError(
                    f"写入记录分区身份与目标 ({exchange}/{norm_mtype}/{norm_sym}/{data_type}/{timeframe}) 不一致"
                )
            if not rec["is_final"]:
                key = (exchange, norm_mtype, norm_sym, timeframe, rec["event_time"])
                self._unfinalized_cache[key] = rec
                unfinalized_updated += 1
                continue
            cache_key = (exchange, norm_mtype, norm_sym, timeframe, rec["event_time"])
            self._unfinalized_cache.pop(cache_key, None)
            final_candidates.append(rec)

        if not final_candidates:
            return {"written_paths": [], "unfinalized_updated": unfinalized_updated, "assigned_versions": []}

        # 同批次顺序无关预检查：同一接收时间、同一来源出现不同业务内容必须确定性拒绝
        batch_rx_sigs: dict[tuple[Any, ...], tuple[Any, ...]] = {}
        for rec in final_candidates:
            sub = rec.get("rate_kind", "") if data_type == "funding_rate" else ""
            rk = (rec["event_time"], sub, rec["availability_basis"], rec["received_time"])
            bsig = self._business_signature(data_type, rec)
            if rk in batch_rx_sigs and batch_rx_sigs[rk] != bsig:
                raise DataConflictError(
                    f"同接收时间存在不同业务内容冲突: key={rk}"
                )
            batch_rx_sigs[rk] = bsig

        # R2-P0-02 问题 C: 统一按 (event_time, received_time) 升序处理，确保 [A30, A05] 与 [A05, A30] 顺序无关
        indexed_candidates = sorted(
            enumerate(final_candidates),
            key=lambda item: (item[1]["event_time"], item[1]["received_time"]),
        )
        ordered_candidates = [item[1] for item in indexed_candidates]
        orig_indices = [item[0] for item in indexed_candidates]

        partition_key = self.store.resource_key(exchange, norm_mtype, norm_sym, data_type, timeframe)
        base_dir = self.store.parquet_root / exchange / norm_mtype / norm_sym / data_type / timeframe
        with self.store.index_store.partition_lock(partition_key):
            self.store.index_store.ensure_partition_ready_or_fail(partition_key, base_dir=base_dir)
            # FINAL-P0-02: 正式 CONFIRMED Funding 记录写入前强制校验 SQLite 权威证明表
            # 预检查阶段仅收集 pending_proof_links，严禁在冲突校验与正式提交前提前写入证明关联
            pending_proof_links: list[tuple[str, str]] = []
            if data_type == "funding_rate":
                for rec in ordered_candidates:
                    if rec.get("funding_interval_status") == "CONFIRMED":
                        ev_id = rec.get("interval_evidence_id")
                        proof = self.store.index_store.get_funding_schedule_proof(str(ev_id or ""))
                        if proof is None:
                            raise DataContractError(
                                f"FINAL-P0-02: CONFIRMED Funding 证明 {ev_id!r} 不存在于权威证明表 funding_schedule_proofs"
                            )
                        if (
                            proof["exchange"] != rec["exchange"].strip().lower()
                            or proof["symbol"] != rec["symbol"].strip().upper()
                            or proof["interval_hours"] != int(rec["funding_interval_hours"])
                            or proof["source"] != str(rec["interval_source"]).strip()
                            or proof["evidence_type"] != "EXCHANGE_OFFICIAL_SCHEDULE"
                            or proof["schedule_version_id"] != str(rec["schedule_version_id"]).strip()
                            or proof["verified_at"] != rec["interval_verified_at"]
                        ):
                            raise DataContractError(
                                f"FINAL-P0-02: CONFIRMED Funding 证明 {ev_id!r} 内容与行情记录不匹配"
                            )
                        ev_t = rec["event_time"]
                        if ev_t < proof["effective_from"] or (
                            proof["effective_to"] is not None and ev_t >= proof["effective_to"]
                        ):
                            raise DataContractError(
                                f"FINAL-P0-02: Funding 事件时间 {ev_t.isoformat()} 不在证明有效范围"
                            )
                        if rec["availability_basis"] == AvailabilityBasis.OBSERVED_LIVE.value and proof["verified_at"] > rec["available_time"]:
                            raise DataContractError(
                                "FINAL-P0-02: 观察模式禁止使用晚于 available_time 才验证的未来周期证明"
                            )
                        ev_mk = compute_market_event_key(
                            exchange=exchange,
                            market_type=norm_mtype,
                            symbol=norm_sym,
                            data_type=data_type,
                            timeframe=timeframe,
                            event_time=ev_t,
                            subtype=rec.get("rate_kind", ""),
                        )
                        pending_proof_links.append((ev_mk, str(ev_id)))

            obs_checks: list[tuple[str, str, str, datetime, str]] = []
            me_keys: list[str] = []
            for rec in ordered_candidates:
                sub = rec.get("rate_kind", "") if data_type == "funding_rate" else ""
                mk = compute_market_event_key(
                    exchange=exchange, market_type=norm_mtype, symbol=norm_sym,
                    data_type=data_type, timeframe=timeframe, event_time=rec["event_time"], subtype=sub,
                )
                me_keys.append(mk)
                oid = compute_observation_id(
                    market_event_key=mk,
                    availability_basis=rec["availability_basis"],
                    received_time=rec["received_time"],
                )
                obs_checks.append((oid, mk, rec["availability_basis"], rec["received_time"], compute_business_hash(data_type, rec)))

            # FINAL-P1-02-A: 旧版 3 字段 Funding 签名检查必须先于观察 Hash 冲突及精确重放快捷返回
            idx_versions = self.store.index_store.load_versions_for_events(me_keys)
            if data_type == "funding_rate":
                for mk, v_rows in idx_versions.items():
                    if any(is_legacy_funding_signature(item[1]) for item in v_rows):
                        raise DataContractError(
                            f"MIGRATION_REQUIRED: 事件 {mk} 存在旧版 3 字段 Funding 业务签名，"
                            "禁止静默升级、精确重放旁路或覆盖不可变历史归档"
                        )

            idempotent_oids = self.store.index_store.validate_observations_no_conflict(obs_checks)

            existing_map: dict[tuple[Any, ...], list[tuple[int, tuple[Any, ...], str, datetime, datetime]]] = {}
            for rec, mk in zip(ordered_candidates, me_keys):
                sub = rec.get("rate_kind", "") if data_type == "funding_rate" else ""
                id_key = (rec["event_time"], sub)
                if mk in idx_versions and id_key not in existing_map:
                    existing_map[id_key] = list(idx_versions[mk])

            to_append: list[dict[str, Any]] = []
            obs_evidence_entries: list[dict[str, Any]] = []
            ordered_assigned: list[str] = []

            for rec, obs_item in zip(ordered_candidates, obs_checks):
                oid, mk, _, _, biz_hash = obs_item
                if oid in idempotent_oids:
                    existing_obs = self.store.index_store.get_observation(oid)
                    if existing_obs is not None:
                        ordered_assigned.append(f"v{existing_obs['data_version_num']}")
                        continue

                sub = rec.get("rate_kind", "") if data_type == "funding_rate" else ""
                id_key = (rec["event_time"], sub)
                biz_sig = self._business_signature(data_type, rec)
                rec_basis = rec["availability_basis"]
                rec_rx = rec["received_time"]

                known_all = existing_map.setdefault(id_key, [])
                global_max = max((item[0] for item in known_all), default=0)
                basis_chain = [item for item in known_all if item[2] == rec_basis]

                if not basis_chain:
                    target_ver = global_max + 1
                    known_all.append((target_ver, biz_sig, rec_basis, rec_rx, rec_rx))
                else:
                    if data_type == "funding_rate" and any(is_legacy_funding_signature(item[1]) for item in basis_chain):
                        raise DataContractError(
                            "MIGRATION_REQUIRED: 检测到旧版 3 字段 Funding 业务签名，"
                            "禁止静默升级、虚假升版或覆盖不可变历史归档"
                        )
                    basis_sorted = sorted(basis_chain, key=lambda x: (x[3], x[0]))
                    exact_match = next((item for item in basis_sorted if item[3] == rec_rx), None)
                    if exact_match is not None:
                        v_k, sig_k, _, _, _ = exact_match
                        if sig_k != biz_sig:
                            raise DataConflictError(
                                f"同一接收时间 ({rec_rx.isoformat()}) 存在不同业务内容冲突（历史版本 v{v_k}）"
                            )
                        ordered_assigned.append(f"v{v_k}")
                        continue

                    earliest_ver, earliest_sig, _, earliest_rx, _ = basis_sorted[0]
                    latest_ver, latest_sig, _, latest_first_rx, latest_last_rx = basis_sorted[-1]

                    if rec_rx > latest_last_rx:
                        if biz_sig == latest_sig:
                            obs_evidence_entries.append({
                                "observation_id": oid,
                                "market_event_key": mk,
                                "availability_basis": rec_basis,
                                "received_time": rec_rx,
                                "data_version_num": latest_ver,
                                "biz_hash": biz_hash,
                            })
                            for idx, item in enumerate(known_all):
                                if item[0] == latest_ver:
                                    known_all[idx] = (latest_ver, latest_sig, rec_basis, latest_first_rx, rec_rx)
                                    break
                            ordered_assigned.append(f"v{latest_ver}")
                            continue
                        target_ver = global_max + 1
                        known_all.append((target_ver, biz_sig, rec_basis, rec_rx, rec_rx))
                    elif rec_rx < earliest_rx:
                        if (
                            len(basis_sorted) == 1
                            and biz_sig == earliest_sig
                            and rec_basis != AvailabilityBasis.UNVERIFIED_FINAL_ONLY.value
                        ):
                            target_ver = earliest_ver
                            for idx, item in enumerate(known_all):
                                if item[0] == earliest_ver:
                                    known_all[idx] = (earliest_ver, earliest_sig, rec_basis, rec_rx, max(item[4], rec_rx))
                                    break
                        else:
                            raise DataConflictError(
                                f"反序导入冲突：新记录 received_time ({rec_rx.isoformat()}) 早于已有历史版本，无法可靠判定修订归属"
                            )
                    else:
                        # rec_rx 落入 [earliest_rx, latest_last_rx] 区间内
                        owner_item = basis_sorted[0]
                        for item in basis_sorted:
                            if item[3] <= rec_rx:
                                owner_item = item
                            else:
                                break
                        v_i, sig_i, _, f_i, l_i = owner_item
                        if biz_sig == sig_i:
                            obs_evidence_entries.append({
                                "observation_id": oid,
                                "market_event_key": mk,
                                "availability_basis": rec_basis,
                                "received_time": rec_rx,
                                "data_version_num": v_i,
                                "biz_hash": biz_hash,
                            })
                            for idx, item in enumerate(known_all):
                                if item[0] == v_i:
                                    known_all[idx] = (v_i, sig_i, rec_basis, f_i, max(l_i, rec_rx))
                                    break
                            ordered_assigned.append(f"v{v_i}")
                            continue
                        raise DataConflictError(
                            f"反序导入冲突：received_time ({rec_rx.isoformat()}) 落入历史版本 v{v_i} 已确认观察区间 [{f_i.isoformat()}, {l_i.isoformat()}] 但业务内容不一致"
                        )

                target_ver_str = f"v{target_ver}"
                clean_row = dict(rec)
                clean_row["data_version"] = target_ver_str
                clean_row.pop("data_version_num", None)
                clean_row.pop("content_hash", None)
                clean_row.pop("revision_id", None)
                normalized = validate_market_row(data_type, clean_row)
                to_append.append(normalized)
                ordered_assigned.append(target_ver_str)

            # 恢复与输入顺序一致的 assigned_versions
            assigned_versions = [""] * len(ordered_assigned)
            for orig_i, ver_s in zip(orig_indices, ordered_assigned):
                assigned_versions[orig_i] = ver_s

            if not to_append:
                if obs_evidence_entries:
                    self.store.index_store.record_observation_evidence(
                        partition_key=partition_key, entries=obs_evidence_entries
                    )
                for ev_mk, ev_id in pending_proof_links:
                    self.store.index_store.link_funding_event_proof(
                        market_event_key=ev_mk,
                        interval_evidence_id=ev_id,
                    )
                return {
                    "written_paths": [],
                    "inserted_rows": 0,
                    "unfinalized_updated": unfinalized_updated,
                    "assigned_versions": assigned_versions,
                }

            written_paths = self.store.append_market_data_batch(
                exchange=exchange,
                market_type=norm_mtype,
                symbol=norm_sym,
                data_type=data_type,
                timeframe=timeframe,
                rows=to_append,
                extra_observation_entries=obs_evidence_entries,
            )
            for ev_mk, ev_id in pending_proof_links:
                self.store.index_store.link_funding_event_proof(
                    market_event_key=ev_mk,
                    interval_evidence_id=ev_id,
                )
            return {
                "written_paths": written_paths,
                "inserted_rows": len(to_append),
                "unfinalized_updated": unfinalized_updated,
                "assigned_versions": assigned_versions,
            }
