"""DuckDB + Parquet 增量分区存储与行情数据契约校验 (P1-02)。"""

from __future__ import annotations

import os
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq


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


class DataContractError(ValueError):
    """行情数据不符合契约（空值、非 UTC 时间、字段缺失或类型错误）。"""


def _validate_and_normalize_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if not rows:
        raise DataContractError("写入 Parquet 的记录不能为空")

    dedup: dict[tuple[Any, ...], dict[str, Any]] = {}
    for row in rows:
        normalized = dict(row)
        for col in REQUIRED_METADATA_COLUMNS:
            if col not in normalized or normalized[col] is None:
                raise DataContractError(f"缺失必要契约字段 {col!r}（禁止静默填补）")
            if isinstance(normalized[col], str) and not normalized[col].strip():
                raise DataContractError(f"契约字段 {col!r} 不能为空字符串")

        for tcol in TIME_COLUMNS:
            dt = normalized[tcol]
            if not isinstance(dt, datetime):
                raise DataContractError(f"时间字段 {tcol!r} 必须为 datetime，当前为 {type(dt).__name__}")
            if dt.tzinfo is None or dt.utcoffset() is None:
                raise DataContractError(f"时间字段 {tcol!r} 必须带时区（禁止 naive datetime）: {dt!r}")
            normalized[tcol] = dt.astimezone(timezone.utc)

        key = (
            normalized["exchange"],
            normalized["market_type"],
            normalized["symbol"],
            normalized["data_type"],
            normalized["timeframe"],
            normalized["event_time"],
            normalized["data_version"],
        )
        # 保留同批次内最新一条（按 received_time）
        prev = dedup.get(key)
        if prev is None or normalized["received_time"] >= prev["received_time"]:
            dedup[key] = normalized

    return list(dedup.values())


class DuckDBParquetStore:
    """管理本地/云端 Parquet 增量分区文件与 DuckDB 只读/分析查询。"""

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
    ) -> list[Path]:
        """正式增量行情批次原子写入接口（按月分区，不可变批次文件，绝不覆盖历史）。"""
        normalized_rows = _validate_and_normalize_rows(rows)

        # 按 event_time 的 UTC 年月分组写入分区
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
        normalized = _validate_and_normalize_rows(enriched)

        target_dir = (
            self.parquet_root / "_test_fixtures" / exchange / market_type / symbol / timeframe
        )
        target_dir.mkdir(parents=True, exist_ok=True)
        target_file = target_dir / f"fixture_{uuid.uuid4().hex[:8]}.parquet"
        pq.write_table(pa.Table.from_pylist(normalized), target_file)
        return target_file

    # 兼容 PHASE 1 已有调用，明确标记仅作测试 Fixture 使用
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

    def query_deduplicated_series(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
    ) -> list[dict[str, Any]]:
        """跨多批次 Parquet 分片读取并按 (event_time, data_version) 确定性去重。"""
        base_dir = (
            self.parquet_root / exchange / market_type / symbol / data_type / timeframe
        )
        if not base_dir.exists():
            return []
        glob_pattern = str(base_dir / "*" / "part_*.parquet")
        con = duckdb.connect(str(self.duckdb_path))
        try:
            rel = con.execute(
                """
                SELECT * FROM (
                    SELECT *,
                           ROW_NUMBER() OVER (
                               PARTITION BY exchange, market_type, symbol, data_type, timeframe, event_time
                               ORDER BY data_version DESC, received_time DESC
                           ) AS _rn
                    FROM read_parquet(?)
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
