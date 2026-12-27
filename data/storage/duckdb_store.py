"""DuckDB + Parquet 增量分区存储、受控资源绑定与 Point-in-Time 双查询引擎 (PHASE 2.1)。"""

from __future__ import annotations

import hashlib
import os
import uuid
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any

import duckdb
import pyarrow.parquet as pq
from pydantic import ValidationError

from core.security import ActorRole, DataAccessScope, DataZone, PermissionGuard, SecurityViolationError
from data.contracts import (
    AvailabilityBasis,
    DataConflictError,
    DataContractError,
    NotImplementedDataContractError,
    compute_business_hash,
    compute_business_signature,
    to_arrow_table,
    validate_market_row,
)
from data.storage.index_store import (
    PartitionIndexStore,
    compute_market_event_key,
    compute_observation_id,
)

REQUIRED_METADATA_COLUMNS = (
    "source",
    "symbol",
    "exchange",
    "market_type",
    "data_type",
    "timeframe",
    "event_time",
    "available_time",
    "received_time",
    "data_version",
)

_MONITOR_AND_REALTIME_ROLES: set[ActorRole] = {
    ActorRole.SYSTEM_CORE,
    ActorRole.RISK_ENGINE,
    ActorRole.EXECUTION_BOT,
    ActorRole.HUMAN_ADMIN,
}


class PITQueryMode(str, Enum):
    OBSERVED_AS_OF = "OBSERVED_AS_OF"
    MARKET_AS_OF = "MARKET_AS_OF"
    EXPLORATORY_ESTIMATED = "EXPLORATORY_ESTIMATED"


def _ensure_utc(dt: datetime, name: str) -> datetime:
    if not isinstance(dt, datetime):
        raise DataContractError(f"时间字段 {name!r} 必须为 datetime")
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise DataContractError(f"时间字段 {name!r} 必须带时区（禁止 naive datetime）: {dt!r}")
    return dt.astimezone(timezone.utc)


def _normalize_result_row(row_dict: dict[str, Any]) -> dict[str, Any]:
    for k, v in row_dict.items():
        if isinstance(v, datetime):
            row_dict[k] = v.astimezone(timezone.utc) if v.tzinfo else v.replace(tzinfo=timezone.utc)
    return row_dict
def _identity_key(row: dict[str, Any]) -> tuple[Any, ...]:
    subtype = row.get("rate_kind", "") if row.get("data_type") == "funding_rate" else ""
    return (row["event_time"], subtype)


class DuckDBParquetStore:
    """管理本地/云端 Parquet 增量分区文件、受信任数据区绑定与 DuckDB PIT 查询。"""

    def __init__(
        self,
        duckdb_path: Path,
        parquet_root: Path,
        *,
        allow_sealed_holdout_raw_for_tests: bool = False,
    ) -> None:
        self.duckdb_path = duckdb_path
        self.parquet_root = parquet_root
        self.duckdb_path.parent.mkdir(parents=True, exist_ok=True)
        self.parquet_root.mkdir(parents=True, exist_ok=True)
        # 受信任的资源->数据区域注册表，不轻信调用方传参
        self._resource_zones: dict[str, DataZone] = {}
        self._registry_frozen: bool = False
        # 正式封存原始数据在 PHASE 2.7 完成前默认关闭，仅测试 Fixture 可显式启用以验证角色矩阵
        self._allow_sealed_holdout_raw_for_tests = allow_sealed_holdout_raw_for_tests
        self.index_store = PartitionIndexStore(self.parquet_root / "_metadata" / "ingestion_index.db")

    @staticmethod
    def resource_key(
        exchange: str, market_type: str, symbol: str, data_type: str, timeframe: str
    ) -> str:
        return f"{exchange}/{market_type}/{symbol}/{data_type}/{timeframe}"

    def register_resource_zone(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
        zone: DataZone,
        actor_role: ActorRole,
    ) -> None:
        if actor_role not in {ActorRole.SYSTEM_CORE, ActorRole.HUMAN_ADMIN}:
            raise SecurityViolationError(
                f"权限拦截：角色 {actor_role.value} 禁止注册或修改数据区域绑定"
            )
        if self._registry_frozen:
            raise SecurityViolationError("数据区域注册表已冻结为只读，禁止运行时修改资源绑定")
        key = self.resource_key(exchange, market_type, symbol, data_type, timeframe)
        existing = self._resource_zones.get(key)
        if existing is not None and existing != zone:
            raise SecurityViolationError(
                f"禁止冲突重绑定资源 {key}: 已有={existing.value}, 试图改为={zone.value}"
            )
        self._resource_zones[key] = zone

    def freeze_resource_registry(self) -> None:
        """初始化阶段完成后冻结资源区域注册表为只读。"""
        self._registry_frozen = True

    def _authorize_formal_data_access(
        self,
        *,
        actor_role: ActorRole,
        exchange: str,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
        claimed_zone: DataZone | None = None,
        require_monitor_role: bool = False,
        monitor_action: str = "",
    ) -> DataZone:
        """所有正式行情读取入口的统一受控权限边界检查。"""
        if require_monitor_role and actor_role not in _MONITOR_AND_REALTIME_ROLES:
            raise SecurityViolationError(
                f"角色 {actor_role.value} 禁止执行 {monitor_action}，历史研究必须使用受控 PIT 接口"
            )
        trusted_zone = self.resolve_trusted_zone(
            exchange=exchange,
            market_type=market_type,
            symbol=symbol,
            data_type=data_type,
            timeframe=timeframe,
            claimed_zone=claimed_zone,
        )
        if (
            trusted_zone == DataZone.SEALED_HOLDOUT
            and not self._allow_sealed_holdout_raw_for_tests
        ):
            raise SecurityViolationError(
                "正式封存原始数据 (Sealed Holdout) 在完成冻结数据集与独立审计前默认关闭"
            )
        PermissionGuard.assert_data_zone_access(
            actor_role, trusted_zone, DataAccessScope.RAW_DATASET
        )
        return trusted_zone

    def resolve_trusted_zone(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
        claimed_zone: DataZone | None = None,
    ) -> DataZone:
        """从受信任注册表解析真实 DataZone；未注册资源默认视为 SEALED_HOLDOUT 受限拒绝，不轻信调用方声明。"""
        key = self.resource_key(exchange, market_type, symbol, data_type, timeframe)
        trusted = self._resource_zones.get(key)
        if trusted is None:
            raise SecurityViolationError(
                f"未注册受信任数据区域绑定 ({key})，默认拒绝访问（防止伪造 data_zone 绕过）"
            )
        if claimed_zone is not None and claimed_zone != trusted:
            raise SecurityViolationError(
                f"资源 {key} 实际绑定区域为 {trusted.value}，拒绝调用方越权声明 {claimed_zone.value}"
            )
        return trusted

    def _load_existing_fingerprints(self, base_dir: Path) -> dict[tuple[Any, ...], tuple[str, datetime]]:
        """加载目标分区已有落盘记录的 (event_time, subtype, data_version_num) -> (content_hash, received_time)。"""
        if not base_dir.exists():
            return {}
        files = sorted(base_dir.glob("*/part_*.parquet"))
        if not files:
            return {}
        glob_pattern = str(base_dir / "*" / "part_*.parquet")
        con = duckdb.connect(str(self.duckdb_path))
        try:
            cols_info = con.execute(
                "DESCRIBE SELECT * FROM read_parquet(?)", [glob_pattern]
            ).fetchall()
            col_names = {r[0] for r in cols_info}
            subtype_expr = "rate_kind" if "rate_kind" in col_names else "''"
            rows = con.execute(
                f"""
                SELECT event_time, {subtype_expr} AS _sub, data_version_num, content_hash, MIN(received_time) AS first_rx
                FROM read_parquet(?)
                GROUP BY event_time, _sub, data_version_num, content_hash
                """,
                [glob_pattern],
            ).fetchall()
            out: dict[tuple[Any, ...], tuple[str, datetime]] = {}
            for ev_t, sub, ver_num, chash, rx in rows:
                ev_utc = ev_t.astimezone(timezone.utc) if ev_t.tzinfo else ev_t.replace(tzinfo=timezone.utc)
                rx_utc = rx.astimezone(timezone.utc) if rx.tzinfo else rx.replace(tzinfo=timezone.utc)
                out[(ev_utc, sub or "", int(ver_num))] = (str(chash), rx_utc)
            return out
        finally:
            con.close()

    def append_market_data_batch(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
        rows: list[dict[str, Any]],
        extra_observation_entries: list[dict[str, Any]] | None = None,
        proof_links: list[tuple[str, str]] | None = None,
    ) -> list[Path]:
        """正式增量行情批次写入（强制完整契约、同版本重复幂等、同版本内容冲突拒绝、不可变月分区）。"""
        if not rows:
            raise DataContractError("写入 Parquet 的记录不能为空")

        validated: list[dict[str, Any]] = []
        for raw in rows:
            for col in REQUIRED_METADATA_COLUMNS:
                if col not in raw or raw[col] is None:
                    raise DataContractError(f"缺失必要契约字段 {col!r}（禁止静默填补）")
            try:
                rec = validate_market_row(data_type, raw)
            except ValidationError as exc:
                raise DataContractError(f"行情数据契约校验失败: {exc}") from exc
            if (
                rec["exchange"] != exchange
                or rec["market_type"] != market_type
                or rec["symbol"] != symbol
                or rec["data_type"] != data_type
                or rec["timeframe"] != timeframe
            ):
                raise DataContractError("批次内记录的分区键与目标分区参数不一致")
            validated.append(rec)

        # 按 received_time 升序处理，确保同批重复时保留首次可见时间
        validated.sort(key=lambda r: r["received_time"])

        partition_key = self.resource_key(exchange, market_type, symbol, data_type, timeframe)
        base_dir = self.parquet_root / exchange / market_type / symbol / data_type / timeframe

        with self.index_store.partition_lock(partition_key):
            self.index_store.ensure_partition_ready_or_fail(partition_key, base_dir=base_dir)
            me_keys: list[str] = []
            obs_checks: list[tuple[str, str, str, datetime, str]] = []
            for rec in validated:
                ev_t, sub = _identity_key(rec)
                mk = compute_market_event_key(
                    exchange=exchange, market_type=market_type, symbol=symbol,
                    data_type=data_type, timeframe=timeframe, event_time=ev_t, subtype=sub,
                )
                me_keys.append(mk)
                oid = compute_observation_id(
                    market_event_key=mk,
                    availability_basis=rec["availability_basis"],
                    received_time=rec["received_time"],
                )
                obs_checks.append((oid, mk, rec["availability_basis"], rec["received_time"], compute_business_hash(data_type, rec)))

            # P0-01: READY 分区直接从索引 O(batch_size) 查询指纹，绝不扫描全历史 Parquet
            idx_fps = self.index_store.load_fingerprints_for_events(me_keys)
            existing: dict[tuple[Any, ...], tuple[str, datetime]] = {}
            for rec, me_key in zip(validated, me_keys):
                ev_t, sub = _identity_key(rec)
                vnum = int(rec["data_version_num"])
                if (me_key, vnum) in idx_fps:
                    existing[(ev_t, sub, vnum)] = idx_fps[(me_key, vnum)]

            seen_in_batch: dict[tuple[Any, ...], str] = {}
            to_write: list[dict[str, Any]] = []
            obs_to_check: list[tuple[str, str, str, datetime, str]] = []
            batch_extra_obs: list[dict[str, Any]] = []

            for rec, obs_item in zip(validated, obs_checks):
                ev_t, sub = _identity_key(rec)
                fp_key = (ev_t, sub, int(rec["data_version_num"]))
                chash = str(rec["content_hash"])

                if fp_key in existing:
                    old_hash, first_rx = existing[fp_key]
                    if old_hash != chash:
                        raise DataConflictError(
                            f"同版本内容冲突（历史已存在不同内容）: key={fp_key}, existing={old_hash[:12]}, new={chash[:12]}"
                        )
                    if rec["received_time"] >= first_rx:
                        # R3-P0-02: 正式修订已存在时不重复写 Parquet，但必须持久化新观察身份
                        obs_to_check.append(obs_item)
                        batch_extra_obs.append({
                            "observation_id": obs_item[0],
                            "market_event_key": obs_item[1],
                            "availability_basis": obs_item[2],
                            "received_time": obs_item[3],
                            "data_version_num": int(rec["data_version_num"]),
                            "biz_hash": obs_item[4],
                        })
                        continue
                    if rec["availability_basis"] == AvailabilityBasis.UNVERIFIED_FINAL_ONLY.value:
                        continue
                    existing[fp_key] = (old_hash, rec["received_time"])
                    to_write.append(rec)
                    obs_to_check.append(obs_item)
                    continue

                if fp_key in seen_in_batch:
                    if seen_in_batch[fp_key] != chash:
                        raise DataConflictError(
                            f"同批次同版本内容冲突: key={fp_key}"
                        )
                    # R2-P0-02 问题 C: 同批重复观察（如 [A05, A30] 的 A30）也必须随本批原子持久化其 observation_id
                    obs_to_check.append(obs_item)
                    batch_extra_obs.append({
                        "observation_id": obs_item[0],
                        "market_event_key": obs_item[1],
                        "availability_basis": obs_item[2],
                        "received_time": obs_item[3],
                        "data_version_num": int(rec["data_version_num"]),
                        "biz_hash": obs_item[4],
                    })
                    continue

                seen_in_batch[fp_key] = chash
                existing[fp_key] = (chash, rec["received_time"])
                to_write.append(rec)
                obs_to_check.append(obs_item)

            # P0-03 / BF-06: 同一 observation_id 不得因 data_version_num 不同绕过冲突校验
            all_extra_obs = list(extra_observation_entries or []) + batch_extra_obs
            extra_obs_checks = [
                (e["observation_id"], e["market_event_key"], e["availability_basis"], e["received_time"], e["biz_hash"])
                for e in all_extra_obs
            ]
            idempotent_oids = self.index_store.validate_observations_no_conflict(obs_to_check + extra_obs_checks)
            final_to_write = [
                rec for rec in to_write
                if compute_observation_id(
                    market_event_key=compute_market_event_key(
                        exchange=exchange, market_type=market_type, symbol=symbol,
                        data_type=data_type, timeframe=timeframe, event_time=_identity_key(rec)[0], subtype=_identity_key(rec)[1],
                    ),
                    availability_basis=rec["availability_basis"],
                    received_time=rec["received_time"],
                ) not in idempotent_oids
            ]
            filtered_extra_obs = [e for e in all_extra_obs if e["observation_id"] not in idempotent_oids]

            if not final_to_write:
                if filtered_extra_obs or proof_links:
                    self.index_store.record_observation_evidence(
                        partition_key=partition_key,
                        entries=filtered_extra_obs,
                        proof_links=proof_links,
                    )
                return []

            by_month: dict[str, list[dict[str, Any]]] = {}
            for r in final_to_write:
                ym = r["event_time"].strftime("%Y-%m")
                by_month.setdefault(ym, []).append(r)

            logical_key_src = "|".join(sorted(obs_item[0] for obs_item in obs_to_check if obs_item[0] not in idempotent_oids))
            logical_key = hashlib.sha256(f"{partition_key}|{logical_key_src}".encode("utf-8")).hexdigest()
            batch_id = f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}_{logical_key[:8]}_{uuid.uuid4().hex[:4]}"

            self.index_store.begin_logical_batch(
                batch_id=batch_id,
                logical_key=logical_key,
                partition_key=partition_key,
                expected_files=len(by_month),
            )

            files_meta: list[dict[str, Any]] = []
            written_paths: list[Path] = []
            try:
                for ym, month_rows in sorted(by_month.items()):
                    part_dir = base_dir / ym
                    part_dir.mkdir(parents=True, exist_ok=True)
                    tmp_file = part_dir / f".tmp_part_{batch_id}_{ym}.parquet"
                    final_file = part_dir / f"part_{batch_id}_{ym}.parquet"

                    table = to_arrow_table(data_type, month_rows)
                    pq.write_table(table, tmp_file)
                    os.replace(tmp_file, final_file)

                    file_sha256 = hashlib.sha256(final_file.read_bytes()).hexdigest()
                    files_meta.append({
                        "month_key": ym,
                        "parquet_path": final_file,
                        "row_count": len(month_rows),
                        "file_sha256": file_sha256,
                    })
                    written_paths.append(final_file)

                self.index_store.mark_batch_files_ready(
                    batch_id=batch_id,
                    partition_key=partition_key,
                    files_meta=files_meta,
                )

                entries = []
                for mr in final_to_write:
                    ev_t, sub = _identity_key(mr)
                    mk = compute_market_event_key(
                        exchange=exchange, market_type=market_type, symbol=symbol,
                        data_type=data_type, timeframe=timeframe, event_time=ev_t, subtype=sub,
                    )
                    oid = compute_observation_id(
                        market_event_key=mk,
                        availability_basis=mr["availability_basis"],
                        received_time=mr["received_time"],
                    )
                    entries.append({
                        "observation_id": oid,
                        "market_event_key": mk,
                        "availability_basis": mr["availability_basis"],
                        "received_time": mr["received_time"],
                        "data_version_num": int(mr["data_version_num"]),
                        "content_hash": str(mr["content_hash"]),
                        "biz_hash": compute_business_hash(data_type, mr),
                        "biz_sig": list(compute_business_signature(data_type, mr)),
                    })

                self.index_store.commit_logical_batch(
                    batch_id=batch_id,
                    logical_key=logical_key,
                    partition_key=partition_key,
                    files_meta=files_meta,
                    entries=entries,
                    extra_observation_entries=filtered_extra_obs,
                    proof_links=proof_links,
                )
                return written_paths
            except Exception:
                self.index_store.mark_logical_batch_failed(batch_id)
                raise

    def rebuild_partition_index(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
        mode: str = "normal_recovery",
    ) -> dict[str, Any]:
        """R2-P0-01: 区分 normal_recovery (基于可信不可变日志) 与 legacy_migration (历史旧库一次性迁移)。"""
        if mode not in {"normal_recovery", "legacy_migration"}:
            raise DataContractError(f"不支持的索引重建模式: {mode!r}")
        partition_key = self.resource_key(exchange, market_type, symbol, data_type, timeframe)
        base_dir = self.parquet_root / exchange / market_type / symbol / data_type / timeframe
        with self.index_store.partition_lock(partition_key):
            prev_state = self.index_store.get_partition_state(partition_key)
            prev_err = self.index_store.get_partition_last_error(partition_key) or ""
            rebuild_was_incomplete = (
                prev_state == "REBUILDING" or prev_err.startswith("REBUILD_INCOMPLETE:")
            )
            self.index_store.set_partition_state(
                partition_key,
                "REBUILDING",
                last_error="REBUILD_INCOMPLETE: rebuild in progress",
            )
            try:
                journal_events = self.index_store.read_commit_journal(partition_key)
                has_disk_files = base_dir.exists() and any(base_dir.glob("*/part_*.parquet"))

                if mode == "normal_recovery":
                    # R3-P0-01 / FINAL-GATE-01 / CLOSE-01: 先尝试幂等刷新 SQLite journal_outbox，严禁调用 reset_partition_state_for_test 清空完好 SQLite 索引
                    try:
                        flushed = self.index_store.flush_journal_outbox()
                        if flushed > 0:
                            journal_events = self.index_store.read_commit_journal(partition_key)
                    except OSError:
                        pass

                    has_sqlite_committed = self.index_store.has_committed_batches(partition_key)
                    # FINAL-GATE-01 Case 1 & 2 / CLOSE-01:
                    # 仅当 commit_journal 为空且并非从 REBUILDING / REBUILD_INCOMPLETE 中断恢复时，才允许仅基于 SQLite 完好权威清单校验后进入 READY；
                    # 若上次重建中断（持久化的 REBUILD_INCOMPLETE 标记或 REBUILDING 状态）且仍无 commit_journal，
                    # 即使重复调用 normal_recovery 或重启进程，也必须持续保持 RECOVERY_REQUIRED 拒绝 READY。
                    if has_sqlite_committed and not journal_events:
                        if rebuild_was_incomplete:
                            raise DataContractError(
                                f"RECOVERY_REQUIRED: 分区 {partition_key} 上次重建中断 (REBUILD_INCOMPLETE) 且缺少 commit_journal，拒绝将部分索引标记为 READY"
                            )
                        batches = self.index_store.list_committed_batches(partition_key)
                        total_rows = 0
                        for b in batches:
                            pf = Path(b["parquet_path"])
                            if not pf.exists():
                                raise DataContractError(f"RECOVERY_REQUIRED: 已提交文件缺失 {pf}")
                            if hashlib.sha256(pf.read_bytes()).hexdigest() != b["file_sha256"]:
                                raise DataContractError(f"RECOVERY_REQUIRED: 文件 SHA-256 校验失败 {pf}")
                            actual_rows = pq.read_metadata(pf).num_rows
                            if actual_rows != int(b["row_count"]):
                                raise DataContractError(f"RECOVERY_REQUIRED: 文件行数不一致 {pf}")
                            total_rows += actual_rows
                        self.index_store.set_partition_state(
                            partition_key, "READY", indexed_batches=len(batches), indexed_rows=total_rows, last_error=None
                        )
                        return {
                            "partition_key": partition_key,
                            "state": "READY",
                            "mode": mode,
                            "indexed_batches": len(batches),
                            "indexed_rows": total_rows,
                        }

                    has_trusted_lineage = bool(journal_events) or self.index_store.has_any_logical_batches(partition_key)
                    if has_disk_files and not has_trusted_lineage:
                        raise DataContractError(
                            f"RECOVERY_REQUIRED: 分区 {partition_key} 存在历史文件但缺少可信 commit_journal，禁止自动将磁盘文件重注册为 COMMITTED"
                        )
                    if not journal_events and rebuild_was_incomplete:
                        raise DataContractError(
                            f"RECOVERY_REQUIRED: 分区 {partition_key} 上次重建中断 (REBUILD_INCOMPLETE) 且缺少可信 commit_journal"
                        )

                    # FINAL-GATE-01 Case 1: 在写入 SQLite 前预校验全部 journal BATCH_COMMITTED 文件（存在/SHA-256/行数），
                    # 防止 Batch B 损坏时提前提交 Batch A 后在二次恢复中形成半恢复 READY。
                    # Case 5: 基于稳定 event_id（缺省则基于 event_type+batch_id）去重，支持 at-least-once 幂等消费。
                    seen_event_ids: set[str] = set()
                    dedup_events: list[dict[str, Any]] = []
                    for ev in journal_events:
                        eid = ev.get("event_id")
                        if eid:
                            if eid in seen_event_ids:
                                continue
                            seen_event_ids.add(eid)
                        dedup_events.append(ev)

                    seen_batches_pre: set[str] = set()
                    for ev in dedup_events:
                        if ev["event_type"] != "BATCH_COMMITTED":
                            continue
                        bid = ev["payload"]["batch_id"]
                        if bid in seen_batches_pre:
                            continue
                        seen_batches_pre.add(bid)
                        for fm in ev["payload"]["files_meta"]:
                            pf = Path(fm["parquet_path"])
                            if not pf.exists():
                                raise DataContractError(f"RECOVERY_REQUIRED: 日志指向的已提交文件缺失 {pf}")
                            actual_sha = hashlib.sha256(pf.read_bytes()).hexdigest()
                            if actual_sha != fm["file_sha256"]:
                                raise DataContractError(f"RECOVERY_REQUIRED: 文件 SHA-256 校验失败 {pf}")
                            actual_rows = pq.read_metadata(pf).num_rows
                            if actual_rows != int(fm["row_count"]):
                                raise DataContractError(f"RECOVERY_REQUIRED: 文件行数不一致 {pf}")

                    # 同步预校验 SQLite 中已有 COMMITTED 批次（防止 SQLite 独有批次文件缺失/损坏）
                    for b in self.index_store.list_committed_batches(partition_key):
                        pf = Path(b["parquet_path"])
                        if not pf.exists():
                            raise DataContractError(f"RECOVERY_REQUIRED: 已提交文件缺失 {pf}")
                        if hashlib.sha256(pf.read_bytes()).hexdigest() != b["file_sha256"]:
                            raise DataContractError(f"RECOVERY_REQUIRED: 文件 SHA-256 校验失败 {pf}")
                        if pq.read_metadata(pf).num_rows != int(b["row_count"]):
                            raise DataContractError(f"RECOVERY_REQUIRED: 文件行数不一致 {pf}")

                    # 仅从可信 commit_journal 幂等重放恢复（不清空已有完好索引）
                    total_batches = 0
                    total_rows = 0
                    seen_batches: set[str] = set()
                    for ev in dedup_events:
                        etype = ev["event_type"]
                        payload = ev["payload"]
                        if etype == "BATCH_COMMITTED":
                            bid = payload["batch_id"]
                            if bid in seen_batches:
                                continue
                            seen_batches.add(bid)
                            fmeta = payload["files_meta"]
                            self.index_store.begin_logical_batch(
                                batch_id=bid, logical_key=payload.get("logical_key", ""),
                                partition_key=partition_key, expected_files=len(fmeta),
                            )
                            self.index_store.mark_batch_files_ready(
                                batch_id=bid, partition_key=partition_key, files_meta=fmeta
                            )
                            entries = [
                                {
                                    **e,
                                    "received_time": datetime.fromisoformat(e["received_time"]).astimezone(timezone.utc),
                                }
                                for e in payload["entries"]
                            ]
                            extra_obs = [
                                {
                                    **e,
                                    "received_time": datetime.fromisoformat(e["received_time"]).astimezone(timezone.utc),
                                }
                                for e in payload.get("extra_observation_entries", [])
                            ]
                            self.index_store.commit_logical_batch(
                                batch_id=bid,
                                logical_key=payload.get("logical_key", ""),
                                partition_key=partition_key,
                                files_meta=fmeta,
                                entries=entries,
                                extra_observation_entries=extra_obs,
                                write_journal=False,
                            )
                            total_batches += 1
                            total_rows += sum(int(fm["row_count"]) for fm in fmeta)
                        elif etype == "OBS_EVIDENCE":
                            obs_list = [
                                {
                                    **e,
                                    "received_time": datetime.fromisoformat(e["received_time"]).astimezone(timezone.utc),
                                }
                                for e in payload["entries"]
                            ]
                            self.index_store.record_observation_evidence(
                                partition_key=partition_key, entries=obs_list, write_journal=False
                            )
                    self.index_store.set_partition_state(
                        partition_key, "READY", indexed_batches=total_batches, indexed_rows=total_rows
                    )
                    return {
                        "partition_key": partition_key,
                        "state": "READY",
                        "mode": mode,
                        "indexed_batches": total_batches,
                        "indexed_rows": total_rows,
                    }

                # legacy_migration: 仅限无 commit_journal 的旧版历史行情一次性受控迁移
                if journal_events:
                    raise DataContractError(
                        f"分区 {partition_key} 已存在 commit_journal，禁止使用 legacy_migration"
                    )
                if not base_dir.exists():
                    self.index_store.set_partition_state(partition_key, "READY", indexed_batches=0, indexed_rows=0)
                    return {"partition_key": partition_key, "state": "READY", "mode": mode, "indexed_batches": 0, "indexed_rows": 0}

                parquet_files = sorted(base_dir.glob("*/part_*.parquet"))
                total_rows = 0
                total_batches = 0
                con = duckdb.connect(str(self.duckdb_path))
                try:
                    con.execute("SET TimeZone='UTC'")
                    for pf in parquet_files:
                        rel = con.execute("SELECT * FROM read_parquet(?)", [str(pf)])
                        cols = [d[0] for d in rel.description]
                        raw_rows = rel.fetchall()
                        if not raw_rows:
                            continue
                        rows = [_normalize_result_row(dict(zip(cols, r))) for r in raw_rows]
                        file_sha = hashlib.sha256(pf.read_bytes()).hexdigest()
                        bid = f"legacy_{hashlib.sha256(str(pf).encode('utf-8')).hexdigest()[:12]}"
                        ym = pf.parent.name
                        self.index_store.begin_logical_batch(
                            batch_id=bid, logical_key=file_sha, partition_key=partition_key, expected_files=1
                        )
                        fm = [{"month_key": ym, "parquet_path": pf, "row_count": len(rows), "file_sha256": file_sha}]
                        self.index_store.mark_batch_files_ready(batch_id=bid, partition_key=partition_key, files_meta=fm)
                        entries = []
                        for mr in rows:
                            ev_t, sub = _identity_key(mr)
                            mk = compute_market_event_key(
                                exchange=exchange, market_type=market_type, symbol=symbol,
                                data_type=data_type, timeframe=timeframe, event_time=ev_t, subtype=sub,
                            )
                            oid = compute_observation_id(
                                market_event_key=mk,
                                availability_basis=mr["availability_basis"],
                                received_time=mr["received_time"],
                            )
                            entries.append({
                                "observation_id": oid,
                                "market_event_key": mk,
                                "availability_basis": mr["availability_basis"],
                                "received_time": mr["received_time"],
                                "data_version_num": int(mr["data_version_num"]),
                                "content_hash": str(mr["content_hash"]),
                                "biz_hash": compute_business_hash(data_type, mr),
                                "biz_sig": list(compute_business_signature(data_type, mr)),
                            })
                        self.index_store.commit_logical_batch(
                            batch_id=bid, logical_key=file_sha, partition_key=partition_key, files_meta=fm, entries=entries
                        )
                        total_batches += 1
                        total_rows += len(rows)
                finally:
                    con.close()

                self.index_store.set_partition_state(
                    partition_key, "READY", indexed_batches=total_batches, indexed_rows=total_rows
                )
                return {
                    "partition_key": partition_key,
                    "state": "READY",
                    "mode": mode,
                    "indexed_batches": total_batches,
                    "indexed_rows": total_rows,
                }
            except Exception as exc:
                err_msg = str(exc)
                if not err_msg.startswith("REBUILD_INCOMPLETE:"):
                    err_msg = f"REBUILD_INCOMPLETE: {err_msg}"
                self.index_store.set_partition_state(partition_key, "RECOVERY_REQUIRED", last_error=err_msg)
                raise

    def _committed_parquet_files(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
    ) -> list[str]:
        """R2-P0-01: 严禁静默忽略已知缺失的已提交文件；异常状态必须拒绝返回半批数据。"""
        pkey = self.resource_key(exchange, market_type, symbol, data_type, timeframe)
        state = self.index_store.get_partition_state(pkey)
        if state in {"REBUILDING", "INCONSISTENT", "RECOVERY_REQUIRED"}:
            raise DataContractError(f"分区 {pkey} 处于 {state} 状态，拒绝正式数据读取")
        files = self.index_store.list_committed_files(pkey)
        missing = [f for f in files if not Path(f).exists()]
        if missing:
            self.index_store.set_partition_state(
                pkey, "RECOVERY_REQUIRED", last_error=f"已提交文件缺失: {missing[0]}"
            )
            raise DataContractError(
                f"RECOVERY_REQUIRED: 分区 {pkey} 已提交批次文件缺失 ({missing[0]})，严禁静默返回半批数据"
            )
        return files

    def write_test_fixture_parquet(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        timeframe: str,
        rows: list[dict[str, Any]],
        data_type: str = "ohlcv",
    ) -> Path:
        """测试 Fixture 专用写入接口（写入 _test_fixtures 子目录，严禁用于真实行情）。"""
        if not rows:
            raise DataContractError("测试 Fixture 记录不能为空")
        import pyarrow as pa

        target_dir = (
            self.parquet_root / "_test_fixtures" / exchange / market_type / symbol / timeframe
        )
        target_dir.mkdir(parents=True, exist_ok=True)
        target_file = target_dir / f"fixture_{uuid.uuid4().hex[:8]}.parquet"
        pq.write_table(pa.Table.from_pylist(rows), target_file)
        return target_file

    def query_parquet_count(self, parquet_glob_or_file: Path | str) -> int:
        con = duckdb.connect(str(self.duckdb_path))
        try:
            res = con.execute(
                "SELECT COUNT(*) FROM read_parquet(?)", [str(parquet_glob_or_file)]
            ).fetchone()
            return int(res[0]) if res else 0
        finally:
            con.close()

    def query_latest(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
        actor_role: ActorRole,
    ) -> list[dict[str, Any]]:
        """受控最新行情查询：仅限运维/风控/实时监控角色，禁止研究 Agent 绕过 PIT。"""
        self._authorize_formal_data_access(
            actor_role=actor_role,
            exchange=exchange,
            market_type=market_type,
            symbol=symbol,
            data_type=data_type,
            timeframe=timeframe,
            require_monitor_role=True,
            monitor_action="query_latest",
        )

        committed_files = self._committed_parquet_files(
            exchange=exchange, market_type=market_type, symbol=symbol, data_type=data_type, timeframe=timeframe
        )
        if not committed_files:
            return []
        partition_sub = ", rate_kind" if data_type == "funding_rate" else ""
        con = duckdb.connect(str(self.duckdb_path))
        try:
            con.execute("SET TimeZone='UTC'")
            rel = con.execute(
                f"""
                SELECT * FROM (
                    SELECT *,
                           ROW_NUMBER() OVER (
                               PARTITION BY exchange, market_type, symbol, data_type, timeframe, event_time{partition_sub}
                               ORDER BY data_version_num DESC, received_time ASC
                           ) AS _rn
                    FROM read_parquet(?)
                    WHERE is_final = TRUE AND availability_basis IN (?, ?)
                ) t
                WHERE _rn = 1
                ORDER BY event_time ASC
                """,
                [
                    committed_files,
                    AvailabilityBasis.OBSERVED_LIVE.value,
                    AvailabilityBasis.EXCHANGE_HISTORY_RECONSTRUCTED.value,
                ],
            )
            cols = [d[0] for d in rel.description if d[0] != "_rn"]
            rows = rel.fetchall()
            idx_map = [i for i, d in enumerate(rel.description) if d[0] != "_rn"]
            return [_normalize_result_row(dict(zip(cols, (r[i] for i in idx_map)))) for r in rows]
        finally:
            con.close()

    def query_unfinalized_monitor(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
        actor_role: ActorRole,
        data_zone: DataZone | None = None,
    ) -> list[dict[str, Any]]:
        """独立未完成 K 线监控接口：仅限实时风控/运维角色且受真实数据区域绑定约束。"""
        self._authorize_formal_data_access(
            actor_role=actor_role,
            exchange=exchange,
            market_type=market_type,
            symbol=symbol,
            data_type=data_type,
            timeframe=timeframe,
            claimed_zone=data_zone,
            require_monitor_role=True,
            monitor_action="query_unfinalized_monitor",
        )
        committed_files = self._committed_parquet_files(
            exchange=exchange, market_type=market_type, symbol=symbol, data_type=data_type, timeframe=timeframe
        )
        if not committed_files:
            return []
        con = duckdb.connect(str(self.duckdb_path))
        try:
            con.execute("SET TimeZone='UTC'")
            rel = con.execute(
                "SELECT * FROM read_parquet(?) WHERE is_final = FALSE ORDER BY event_time ASC",
                [committed_files],
            )
            cols = [d[0] for d in rel.description]
            return [_normalize_result_row(dict(zip(cols, r))) for r in rel.fetchall()]
        finally:
            con.close()

    def query_point_in_time(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
        decision_time: datetime,
        actor_role: ActorRole,
        data_zone: DataZone | None = None,
        query_mode: PITQueryMode = PITQueryMode.OBSERVED_AS_OF,
        research_as_of: datetime | None = None,
        data_cutoff: datetime | None = None,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        dataset_version_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """受控 Point-in-Time 查询：支持 OBSERVED_AS_OF 与 MARKET_AS_OF，强制仅返回已完成数据。"""
        if dataset_version_id is not None:
            raise NotImplementedError(
                "冻结数据集版本查询 (dataset_version_id) 将在 PHASE 2.7 实现，当前禁止伪造绑定"
            )
        self._authorize_formal_data_access(
            actor_role=actor_role,
            exchange=exchange,
            market_type=market_type,
            symbol=symbol,
            data_type=data_type,
            timeframe=timeframe,
            claimed_zone=data_zone,
        )

        eff_cutoff = _ensure_utc(decision_time, "decision_time")
        if research_as_of is not None:
            eff_cutoff = min(eff_cutoff, _ensure_utc(research_as_of, "research_as_of"))
        if data_cutoff is not None:
            eff_cutoff = min(eff_cutoff, _ensure_utc(data_cutoff, "data_cutoff"))

        where_parts = ["is_final = TRUE", "available_time <= ?"]
        params: list[Any] = [eff_cutoff]

        if query_mode == PITQueryMode.EXPLORATORY_ESTIMATED:
            raise NotImplementedError(
                "模型估算探索性研究模式 (ESTIMATED_CONSERVATIVE_MODEL) 尚未开放，禁止将估算记录静默作为严格历史研究或实时风控数据"
            )
        if query_mode == PITQueryMode.OBSERVED_AS_OF:
            # 必须同时满足系统实际接收时间 <= effective_cutoff，且仅允许 OBSERVED_LIVE 真实观察数据
            where_parts.append("received_time <= ?")
            params.append(eff_cutoff)
            where_parts.append("availability_basis = ?")
            params.append(AvailabilityBasis.OBSERVED_LIVE.value)
        elif query_mode == PITQueryMode.MARKET_AS_OF:
            # 历史市场回补模式：必须具备可信 source_publish_time <= effective_cutoff 且仅限 EXCHANGE_HISTORY_RECONSTRUCTED
            where_parts.append("availability_basis = ?")
            params.append(AvailabilityBasis.EXCHANGE_HISTORY_RECONSTRUCTED.value)
            where_parts.append("source_publish_time IS NOT NULL AND source_publish_time <= ?")
            params.append(eff_cutoff)
        else:
            raise DataContractError(f"不支持的 PITQueryMode: {query_mode!r}")

        if start_time is not None:
            where_parts.append("event_time >= ?")
            params.append(_ensure_utc(start_time, "start_time"))
        if end_time is not None:
            where_parts.append("event_time <= ?")
            params.append(_ensure_utc(end_time, "end_time"))

        committed_files = self._committed_parquet_files(
            exchange=exchange, market_type=market_type, symbol=symbol, data_type=data_type, timeframe=timeframe
        )
        if not committed_files:
            return []
        where_sql = " AND ".join(where_parts)
        partition_sub = ", rate_kind" if data_type == "funding_rate" else ""

        con = duckdb.connect(str(self.duckdb_path))
        try:
            con.execute("SET TimeZone='UTC'")
            rel = con.execute(
                f"""
                SELECT * FROM (
                    SELECT *,
                           ROW_NUMBER() OVER (
                               PARTITION BY exchange, market_type, symbol, data_type, timeframe, event_time{partition_sub}
                               ORDER BY data_version_num DESC, received_time ASC
                           ) AS _rn
                    FROM read_parquet(?)
                    WHERE {where_sql}
                ) t
                WHERE _rn = 1
                ORDER BY event_time ASC
                """,
                [committed_files, *params],
            )
            cols = [d[0] for d in rel.description if d[0] != "_rn"]
            rows = rel.fetchall()
            idx_map = [i for i, d in enumerate(rel.description) if d[0] != "_rn"]
            result = []
            for r in rows:
                item = _normalize_result_row(dict(zip(cols, (r[i] for i in idx_map))))
                item["query_mode"] = query_mode.value
                item["dataset_version_id"] = dataset_version_id
                result.append(item)
            return result
        finally:
            con.close()

    def query_quality_evidence_as_of(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
        decision_time: datetime,
        actor_role: ActorRole,
        data_zone: DataZone | None = None,
        query_mode: PITQueryMode = PITQueryMode.OBSERVED_AS_OF,
        research_as_of: datetime | None = None,
        data_cutoff: datetime | None = None,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
    ) -> list[dict[str, Any]]:
        """P26-P0-02: 受控质量审计证据视图（返回截止时刻前全部已提交历史版本，不修改策略 PIT 语义）。"""
        self._authorize_formal_data_access(
            actor_role=actor_role,
            exchange=exchange,
            market_type=market_type,
            symbol=symbol,
            data_type=data_type,
            timeframe=timeframe,
            claimed_zone=data_zone,
        )

        eff_cutoff = _ensure_utc(decision_time, "decision_time")
        if research_as_of is not None:
            eff_cutoff = min(eff_cutoff, _ensure_utc(research_as_of, "research_as_of"))
        if data_cutoff is not None:
            eff_cutoff = min(eff_cutoff, _ensure_utc(data_cutoff, "data_cutoff"))

        where_parts = ["is_final = TRUE", "available_time <= ?"]
        params: list[Any] = [eff_cutoff]

        if query_mode == PITQueryMode.OBSERVED_AS_OF:
            where_parts.append("received_time <= ?")
            params.append(eff_cutoff)
            where_parts.append("availability_basis = ?")
            params.append(AvailabilityBasis.OBSERVED_LIVE.value)
        elif query_mode == PITQueryMode.MARKET_AS_OF:
            where_parts.append("availability_basis = ?")
            params.append(AvailabilityBasis.EXCHANGE_HISTORY_RECONSTRUCTED.value)
            where_parts.append("source_publish_time IS NOT NULL AND source_publish_time <= ?")
            params.append(eff_cutoff)
        else:
            raise DataContractError(f"不支持的质量审计 query_mode: {query_mode!r}")

        if start_time is not None:
            where_parts.append("event_time >= ?")
            params.append(_ensure_utc(start_time, "start_time"))
        if end_time is not None:
            where_parts.append("event_time < ?")
            params.append(_ensure_utc(end_time, "end_time"))

        committed_files = self._committed_parquet_files(
            exchange=exchange, market_type=market_type, symbol=symbol, data_type=data_type, timeframe=timeframe
        )
        if not committed_files:
            return []
        where_sql = " AND ".join(where_parts)

        con = duckdb.connect(str(self.duckdb_path))
        try:
            con.execute("SET TimeZone='UTC'")
            rel = con.execute(
                f"""
                SELECT * FROM read_parquet(?)
                WHERE {where_sql}
                ORDER BY event_time ASC, data_version_num ASC, received_time ASC
                """,
                [committed_files, *params],
            )
            cols = [d[0] for d in rel.description]
            rows = rel.fetchall()
            result = []
            for r in rows:
                item = _normalize_result_row(dict(zip(cols, r)))
                item["query_mode"] = query_mode.value
                result.append(item)
            return result
        finally:
            con.close()

    def check_health(self) -> tuple[bool, str | None]:
        try:
            con = duckdb.connect(str(self.duckdb_path))
            try:
                con.execute("SELECT 1").fetchone()
            finally:
                con.close()
            return True, None
        except Exception as exc:
            return False, f"duckdb_error: {exc}"
