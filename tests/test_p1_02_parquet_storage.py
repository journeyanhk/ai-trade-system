"""P1-02 Parquet 增量分区、多批次不丢失、幂等去重、内容冲突拒绝与 UTC 契约回归测试。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from core.security import ActorRole, DataZone
from data.contracts import DataConflictError, DataContractError
from data.storage.duckdb_store import DuckDBParquetStore


def _make_row(
    event_time: datetime,
    *,
    close: str = "95000.00",
    data_version: str = "v1",
    received_time: datetime | None = None,
):
    close_t = event_time + timedelta(hours=1)
    return {
        "source": "binance_rest",
        "exchange": "binance",
        "market_type": "spot",
        "symbol": "BTCUSDT",
        "data_type": "ohlcv",
        "timeframe": "1h",
        "event_time": event_time,
        "open_time": event_time,
        "close_time": close_t,
        "available_time": close_t,
        "received_time": received_time or (close_t + timedelta(seconds=2)),
        "data_version": data_version,
        "is_final": True,
        "open": "90000.00",
        "high": "96000.00",
        "low": "89000.00",
        "close": close,
        "volume": "100.00",
    }


def test_p1_02_multi_batch_append_preserves_history_and_deduplicates(tmp_path: Path):
    store = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "parquet")
    store.register_resource_zone(
        exchange="binance",
        market_type="spot",
        symbol="BTCUSDT",
        data_type="ohlcv",
        timeframe="1h",
        zone=DataZone.HISTORICAL_RESEARCH,
        actor_role=ActorRole.SYSTEM_CORE,
    )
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
    assert len(paths1) == 2

    # 第二批增量写入 t2 的修订版 v2 + 完全相同重复 t1 (幂等跳过)
    paths2 = store.append_market_data_batch(
        exchange="binance",
        market_type="spot",
        symbol="BTCUSDT",
        data_type="ohlcv",
        timeframe="1h",
        rows=[
            _make_row(t2, close="91500", data_version="v2", received_time=t2 + timedelta(hours=1, seconds=10)),
            _make_row(t1, close="90000", data_version="v1"),
        ],
    )
    assert len(paths2) == 1  # 仅 2026-12 有新修订 v2，t1 完全重复被幂等跳过
    assert all(p.exists() for p in paths1 + paths2)

    series = store.query_latest(
        exchange="binance",
        market_type="spot",
        symbol="BTCUSDT",
        data_type="ohlcv",
        timeframe="1h",
        actor_role=ActorRole.SYSTEM_CORE,
    )
    assert len(series) == 2
    assert series[0]["close"] == "90000.00000000"
    assert series[1]["close"] == "91500.00000000"
    assert series[1]["data_version"] == "v2"


def test_p1_02_contract_rejects_naive_datetime_null_and_conflict(tmp_path: Path):
    store = DuckDBParquetStore(tmp_path / "m2.duckdb", tmp_path / "parquet")
    naive_dt = datetime(2026, 12, 1, 0, 0, 0)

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

    # 同版本内容冲突必须拒绝
    store.append_market_data_batch(
        exchange="binance",
        market_type="spot",
        symbol="BTCUSDT",
        data_type="ohlcv",
        timeframe="1h",
        rows=[_make_row(utc_dt, close="91000", data_version="v1")],
    )
    with pytest.raises(DataConflictError, match="同版本内容冲突"):
        store.append_market_data_batch(
            exchange="binance",
            market_type="spot",
            symbol="BTCUSDT",
            data_type="ohlcv",
            timeframe="1h",
            rows=[_make_row(utc_dt, close="92000", data_version="v1")],
        )
