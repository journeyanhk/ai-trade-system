"""DuckDB + Parquet 增量分区存储与 Point-in-Time 双查询引擎 (P1-02 & PHASE 2.1)。"""

from __future__ import annotations

import os
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import ValidationError

from core.security import ActorRole, DataAccessScope, DataZone, PermissionGuard
from data.contracts import (
    BaseMarketRecord,
    DataContractError,
    FundingRateRecord,
    OHLCVRecord,
    SpreadSnapshotRecord,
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

TIME_COLUMNS = ("event_time", "available_time", "received_time")


def _ensure_utc(dt: datetime, name: str) -> datetime:
    if not isinstance(dt, datetime):
        raise DataContractError(f"时间字段 {name!r} 必须为 datetime")
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise DataContractError(f"时间字段 {name!r} 必须带时区（禁止 naive datetime）: {dt!r}")
    return dt.astimezone(timezone.utc)


def _validate_and_normalize_rows(
    rows: list[dict[str, Any]],
    *,
    strict_schema: bool = False,
) -> list[dict[str, Any]]:
    if not rows:
        raise DataContractError("写入 Parquet 的记录不能为空")

    dedup: dict[tuple[Any, ...], dict[str, Any]] = {}
    for row in rows:
        for col in REQUIRED_METADATA_COLUMNS:
            if col not in row or row[col] is None:
                raise DataContractError(f"缺失必要契约字段 {col!r}（禁止静默填补）")

        dtype = str(row["data_type"]).strip().lower()
        try:
            if dtype == "ohlcv" and (strict_schema or "close_time" in row):
                normalized = OHLCVRecord(**row).model_dump(mode="python")
            elif dtype == "funding_rate" and (strict_schema or "funding_rate" in row):
                normalized = FundingRateRecord(**row).model_dump(mode="python")
            elif dtype == "spread" and (strict_schema or "bid_price" in row):
                normalized = SpreadSnapshotRecord(**row).model_dump(mode="python")
            else:
                normalized = BaseMarketRecord(**row).model_dump(mode="python")
        except ValidationError as exc:
            raise DataContractError(f"行情数据契约校验失败: {exc}") from exc

        key = (
            normalized["exchange"],
            normalized["market_type"],
            normalized["symbol"],
            normalized["data_type"],
            normalized["timeframe"],
            normalized["event_time"],
            normalized["data_version_num"],
        )
        prev = dedup.get(key)
        if prev is None or normalized["received_time"] >= prev["received_time"]:
            dedup[key] = normalized

    return list(dedup.values())


class DuckDBParquetStore:
    """管理本地/云端 Parquet 增量分区文件与 DuckDB Point-in-Time 查询引擎。"""

    def __init__(self, duckdb_path: Path, parquet_root: Path) -> None:
        self.duckdb_path = duckdb_path
        self.parquet_root = parquet_root
        self.duckdb_path.parent.mkdir(parents=True, exist_ok=True)
        self.parquet_root.mkdir(parents=True, exist_ok=True)

    def append_market_data_batch(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
        rows: list[dict[str, Any]],
        strict_schema: bool = False,
    ) -> list[Path]:
        """正式增量行情批次原子写入接口（按月分区，不可变批次文件，绝不覆盖历史）。"""
        normalized_rows = _validate_and_normalize_rows(rows, strict_schema=strict_schema)

        by_month: dict[str, list[dict[str, Any]]] = {}
        for r in normalized_rows:
            if (
                r["exchange"] != exchange
                or r["market_type"] != market_type
                or r["symbol"] != symbol
                or r["data_type"] != data_type
                or r["timeframe"] != timeframe
            ):
                raise DataContractError("批次内记录的分区键与目标分区参数不一致")
            ym = r["event_time"].strftime("%Y-%m")
            by_month.setdefault(ym, []).append(r)

        written_paths: list[Path] = []
        for ym, month_rows in by_month.items():
            part_dir = (
                self.parquet_root
                / exchange
                / market_type
                / symbol
                / data_type
                / timeframe
                / ym
            )
            part_dir.mkdir(parents=True, exist_ok=True)
            batch_id = f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}_{uuid.uuid4().hex[:8]}"
            tmp_file = part_dir / f".tmp_part_{batch_id}.parquet"
            final_file = part_dir / f"part_{batch_id}.parquet"

            table = pa.Table.from_pylist(month_rows)
            pq.write_table(table, tmp_file)
            os.replace(tmp_file, final_file)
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
        enriched = []
        for r in rows:
            item = dict(r)
            item.setdefault("market_type", market_type)
            item.setdefault("data_type", data_type)
            item.setdefault("timeframe", timeframe)
            enriched.append(item)
        normalized = _validate_and_normalize_rows(enriched, strict_schema=False)

        target_dir = (
            self.parquet_root / "_test_fixtures" / exchange / market_type / symbol / timeframe
        )
        target_dir.mkdir(parents=True, exist_ok=True)
        target_file = target_dir / f"fixture_{uuid.uuid4().hex[:8]}.parquet"
        pq.write_table(pa.Table.from_pylist(normalized), target_file)
        return target_file

    write_ohlcv_parquet = write_test_fixture_parquet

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
        include_unfinalized: bool = False,
    ) -> list[dict[str, Any]]:
        """模式一：查询当前最新数据（按整型 data_version_num DESC, received_time DESC 去重）。"""
        base_dir = (
            self.parquet_root / exchange / market_type / symbol / data_type / timeframe
        )
        if not base_dir.exists():
            return []
        glob_pattern = str(base_dir / "*" / "part_*.parquet")
        final_clause = "TRUE" if include_unfinalized else "is_final = TRUE"
        con = duckdb.connect(str(self.duckdb_path))
        try:
            rel = con.execute(
                f"""
                SELECT * FROM (
                    SELECT *,
                           ROW_NUMBER() OVER (
                               PARTITION BY exchange, market_type, symbol, data_type, timeframe, event_time
                               ORDER BY data_version_num DESC, received_time DESC
                           ) AS _rn
                    FROM read_parquet(?)
                    WHERE {final_clause}
                ) t
                WHERE _rn = 1
                ORDER BY event_time ASC
                """,
                [glob_pattern],
            )
            cols = [d[0] for d in rel.description if d[0] != "_rn"]
            rows = rel.fetchall()
            idx_map = [i for i, d in enumerate(rel.description) if d[0] != "_rn"]
            return [dict(zip(cols, (r[i] for i in idx_map))) for r in rows]
        finally:
            con.close()

    # 向后兼容别名
    query_deduplicated_series = query_latest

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
        data_zone: DataZone,
        research_as_of: datetime | None = None,
        data_cutoff: datetime | None = None,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        include_unfinalized: bool = False,
    ) -> list[dict[str, Any]]:
        """模式二：Point-in-Time 历史决策时刻查询，严格阻断未来数据与越权区访问。"""
        PermissionGuard.assert_data_zone_access(
            actor_role, data_zone, DataAccessScope.RAW_DATASET
        )
        eff_cutoff = _ensure_utc(decision_time, "decision_time")
        if research_as_of is not None:
            eff_cutoff = min(eff_cutoff, _ensure_utc(research_as_of, "research_as_of"))
        if data_cutoff is not None:
            eff_cutoff = min(eff_cutoff, _ensure_utc(data_cutoff, "data_cutoff"))

        where_parts = ["available_time <= ?"]
        params: list[Any] = [eff_cutoff]

        if not include_unfinalized:
            where_parts.append("is_final = TRUE")
        if start_time is not None:
            where_parts.append("event_time >= ?")
            params.append(_ensure_utc(start_time, "start_time"))
        if end_time is not None:
            where_parts.append("event_time <= ?")
            params.append(_ensure_utc(end_time, "end_time"))

        base_dir = (
            self.parquet_root / exchange / market_type / symbol / data_type / timeframe
        )
        if not base_dir.exists():
            return []
        glob_pattern = str(base_dir / "*" / "part_*.parquet")
        where_sql = " AND ".join(where_parts)

        con = duckdb.connect(str(self.duckdb_path))
        try:
            rel = con.execute(
                f"""
                SELECT * FROM (
                    SELECT *,
                           ROW_NUMBER() OVER (
                               PARTITION BY exchange, market_type, symbol, data_type, timeframe, event_time
                               ORDER BY data_version_num DESC, received_time DESC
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
            return [dict(zip(cols, (r[i] for i in idx_map))) for r in rows]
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
