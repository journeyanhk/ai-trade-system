"""P1-02 Parquet 增量分区、多批次不丢失、去重、版本、UTC与空值契约回归测试。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from data.storage.duckdb_store import DataContractError, DuckDBParquetStore


def _make_row(
    event_time: datetime,
    *,
    close: str = "95000.00",
    data_version: str = "v1",
    received_time: datetime | None = None,
):
    return {
        "source": "binance_rest",
        "exchange": "binance",
        "market_type": "spot",
        "symbol": "BTCUSDT",
        "data_type": "ohlcv",
        "timeframe": "1h",
        "event_time": event_time,
        "available_time": event_time + timedelta(hours=1),
        "received_time": received_time or (event_time + timedelta(hours=1, seconds=2)),
        "data_version": data_version,
        "close": close,
    }


def test_p1_02_multi_batch_append_preserves_history_and_deduplicates(tmp_path: Path):
    store = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "parquet")
    t1 = datetime(2026, 11, 30, 23, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)

    # 第一批写入 t1 和 t2 (v1)
    paths1 = store.append_market_data_batch(
        exchange="binance",
        market_type="spot",
        symbol="BTCUSDT",
        data_type="ohlcv",
        timeframe="1h",
        rows=[_make_row(t1, close="90000"), _make_row(t2, close="91000")],
    )
    assert len(paths1) == 2  # 跨越 2026-11 和 2026-12 两个月度分区

    # 第二批增量写入 t2 的修订版 v2 + 批内重复 t1
    paths2 = store.append_market_data_batch(
        exchange="binance",
        market_type="spot",
        symbol="BTCUSDT",
        data_type="ohlcv",
        timeframe="1h",
        rows=[
            _make_row(t2, close="91500", data_version="v2"),
            _make_row(t1, close="90000", data_version="v1"),
        ],
    )
    assert len(paths2) == 2
    # 原有批次文件未被覆盖
    assert all(p.exists() for p in paths1 + paths2)

    # 去重查询：t1 保留，t2 升级为 v2 (91500)
    series = store.query_deduplicated_series(
        exchange="binance",
        market_type="spot",
        symbol="BTCUSDT",
        data_type="ohlcv",
        timeframe="1h",
    )
    assert len(series) == 2
    assert series[0]["close"] == "90000"
    assert series[1]["close"] == "91500"
    assert series[1]["data_version"] == "v2"


def test_p1_02_contract_rejects_naive_datetime_and_null_fields(tmp_path: Path):
    store = DuckDBParquetStore(tmp_path / "m2.duckdb", tmp_path / "parquet")
    naive_dt = datetime(2026, 12, 1, 0, 0, 0)  # 无时区

    with pytest.raises(DataContractError, match="必须带时区"):
        store.append_market_data_batch(
            exchange="binance",
            market_type="spot",
            symbol="BTCUSDT",
            data_type="ohlcv",
            timeframe="1h",
            rows=[_make_row(naive_dt)],
        )

    utc_dt = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    bad_row = _make_row(utc_dt)
    bad_row["data_version"] = None
    with pytest.raises(DataContractError, match="缺失必要契约字段"):
        store.append_market_data_batch(
            exchange="binance",
            market_type="spot",
            symbol="BTCUSDT",
            data_type="ohlcv",
            timeframe="1h",
            rows=[bad_row],
        )
