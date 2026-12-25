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
    to_arrow_table,
    validate_market_row,
)
from data.storage.index_store import (
    PartitionIndexStore,
    compute_business_hash,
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
            me_keys: list[str] = []
            for rec in validated:
                ev_t, sub = _identity_key(rec)
                me_keys.append(
                    compute_market_event_key(
                        exchange=exchange, market_type=market_type, symbol=symbol,
                        data_type=data_type, timeframe=timeframe, event_time=ev_t, subtype=sub,
                    )
                )

            # TD-P2-03: O(batch_size) 增量指纹查询；仅当索引无记录且存在历史文件时按需回退
            idx_fps = self.index_store.load_fingerprints_for_events(me_keys)
            existing: dict[tuple[Any, ...], tuple[str, datetime]] = {}
            if idx_fps:
                for rec, me_key in zip(validated, me_keys):
                    ev_t, sub = _identity_key(rec)
                    vnum = int(rec["data_version_num"])
                    if (me_key, vnum) in idx_fps:
                        existing[(ev_t, sub, vnum)] = idx_fps[(me_key, vnum)]
            elif base_dir.exists() and list(base_dir.glob("*/part_*.parquet")):
                existing = self._load_existing_fingerprints(base_dir)

            seen_in_batch: dict[tuple[Any, ...], str] = {}
            to_write: list[dict[str, Any]] = []

            for rec in validated:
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
                        continue  # 接收时间不早于已有首次观察时间，幂等跳过
                    if rec["availability_basis"] == AvailabilityBasis.UNVERIFIED_FINAL_ONLY.value:
                        continue
                    existing[fp_key] = (old_hash, rec["received_time"])
                    to_write.append(rec)
                    continue

                if fp_key in seen_in_batch:
                    if seen_in_batch[fp_key] != chash:
                        raise DataConflictError(
                            f"同批次同版本内容冲突: key={fp_key}"
                        )
                    continue

                seen_in_batch[fp_key] = chash
                existing[fp_key] = (chash, rec["received_time"])
                to_write.append(rec)

            if not to_write:
                return []

            by_month: dict[str, list[dict[str, Any]]] = {}
            for r in to_write:
                ym = r["event_time"].strftime("%Y-%m")
                by_month.setdefault(ym, []).append(r)

            written_paths: list[Path] = []
            for ym, month_rows in by_month.items():
                part_dir = base_dir / ym
                part_dir.mkdir(parents=True, exist_ok=True)
                batch_id = f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}_{uuid.uuid4().hex[:8]}"
                tmp_file = part_dir / f".tmp_part_{batch_id}.parquet"
                final_file = part_dir / f"part_{batch_id}.parquet"

                table = to_arrow_table(data_type, month_rows)
                pq.write_table(table, tmp_file)
                os.replace(tmp_file, final_file)

                file_sha256 = hashlib.sha256(final_file.read_bytes()).hexdigest()
                entries = []
                for mr in month_rows:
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
                    if data_type == "ohlcv":
                        bsig = [mr["open"], mr["high"], mr["low"], mr["close"], mr["volume"], mr.get("quote_volume"), mr.get("trade_count"), mr["is_final"]]
                    elif data_type == "funding_rate":
                        bsig = [mr["funding_rate"], mr["rate_kind"], mr["is_final"]]
                    elif data_type == "spread":
                        bsig = [mr["bid_price"], mr["ask_price"], mr["is_final"]]
                    else:
                        bsig = [mr["content_hash"]]
                    entries.append({
                        "observation_id": oid,
                        "market_event_key": mk,
                        "availability_basis": mr["availability_basis"],
                        "received_time": mr["received_time"],
                        "data_version_num": int(mr["data_version_num"]),
                        "content_hash": str(mr["content_hash"]),
                        "biz_hash": compute_business_hash(data_type, mr),
                        "biz_sig": bsig,
                    })

                self.index_store.commit_batch_records(
                    batch_id=batch_id,
                    partition_key=partition_key,
                    parquet_path=final_file,
                    row_count=len(month_rows),
                    file_sha256=file_sha256,
                    entries=entries,
                )
                written_paths.append(final_file)

            return written_paths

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

        base_dir = self.parquet_root / exchange / market_type / symbol / data_type / timeframe
        if not base_dir.exists():
            return []
        glob_pattern = str(base_dir / "*" / "part_*.parquet")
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
                    glob_pattern,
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
        base_dir = self.parquet_root / exchange / market_type / symbol / data_type / timeframe
        if not base_dir.exists():
            return []
        glob_pattern = str(base_dir / "*" / "part_*.parquet")
        con = duckdb.connect(str(self.duckdb_path))
        try:
            con.execute("SET TimeZone='UTC'")
            rel = con.execute(
                "SELECT * FROM read_parquet(?) WHERE is_final = FALSE ORDER BY event_time ASC",
                [glob_pattern],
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

        base_dir = self.parquet_root / exchange / market_type / symbol / data_type / timeframe
        if not base_dir.exists():
            return []
        glob_pattern = str(base_dir / "*" / "part_*.parquet")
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
                [glob_pattern, *params],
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
