"""DuckDB + Parquet 基础读写与行情元数据契约验证。"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq


REQUIRED_METADATA_COLUMNS = (
    "source",
    "symbol",
    "exchange",
    "event_time",
    "available_time",
    "received_time",
    "data_version",
)


class DuckDBParquetStore:
    """管理本地/云端 Parquet 分区文件与 DuckDB 只读/分析查询。"""

    def __init__(self, duckdb_path: Path, parquet_root: Path) -> None:
        self.duckdb_path = duckdb_path
        self.parquet_root = parquet_root
        self.duckdb_path.parent.mkdir(parents=True, exist_ok=True)
        self.parquet_root.mkdir(parents=True, exist_ok=True)

    def write_ohlcv_parquet(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        timeframe: str,
        rows: list[dict[str, Any]],
    ) -> Path:
        """写入带完整溯源时间字段的 Parquet 文件（仅用于基础设施与测试 Fixture 验证）。"""
        if not rows:
            raise ValueError("写入 Parquet 的记录不能为空")
        for row in rows:
            for col in REQUIRED_METADATA_COLUMNS:
                if col not in row or row[col] is None:
                    raise ValueError(f"缺失必要元数据字段 {col!r}（禁止静默填补）")

        target_dir = self.parquet_root / exchange / market_type / symbol / timeframe
        target_dir.mkdir(parents=True, exist_ok=True)
        target_file = target_dir / "part_0001.parquet"

        table = pa.Table.from_pylist(rows)
        pq.write_table(table, target_file)
        return target_file

    def query_parquet_count(self, parquet_file: Path) -> int:
        con = duckdb.connect(str(self.duckdb_path))
        try:
            res = con.execute(
                "SELECT COUNT(*) FROM read_parquet(?)", [str(parquet_file)]
            ).fetchone()
            return int(res[0]) if res else 0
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
