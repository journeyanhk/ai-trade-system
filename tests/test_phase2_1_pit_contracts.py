"""PHASE 2.1 数据契约、整型版本排序与 Point-in-Time 防未来数据泄漏测试。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from core.security import ActorRole, DataZone, SecurityViolationError
from data.contracts import (
    DataContractError,
    parse_data_version_num,
    validate_market_row,
)
from data.storage.duckdb_store import DuckDBParquetStore


def _ohlcv_row(
    *,
    event_time: datetime,
    close_time: datetime,
    available_time: datetime,
    received_time: datetime,
    close: str,
    data_version: str = "v1",
    is_final: bool = True,
):
    return {
        "source": "binance_rest",
        "exchange": "binance",
        "market_type": "spot",
        "symbol": "BTCUSDT",
        "data_type": "ohlcv",
        "timeframe": "1h",
        "event_time": event_time,
        "open_time": event_time,
        "close_time": close_time,
        "available_time": available_time,
        "received_time": received_time,
        "data_version": data_version,
        "is_final": is_final,
        "open": "90000.00",
        "high": "91000.00",
        "low": "89500.00",
        "close": close,
        "volume": "123.45",
    }


def test_p2_1_version_num_semantic_ordering_v2_vs_v10():
    assert parse_data_version_num("v1") == 1
    assert parse_data_version_num("v2") == 2
    assert parse_data_version_num("v10") == 10
    assert parse_data_version_num("v10") > parse_data_version_num("v2")

    for bad in ["", "v0", "-1", "invalid", None, True]:
        with pytest.raises(DataContractError):
            parse_data_version_num(bad)  # type: ignore[arg-type]


def test_p2_1_ohlcv_contract_validation_rules():
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)

    # 1. available_time 早于 close_time 必须被拒绝（防止未收盘未来数据）
    bad_early = _ohlcv_row(
        event_time=t0,
        close_time=t1,
        available_time=t0 + timedelta(minutes=30),
        received_time=t0 + timedelta(minutes=30),
        close="90500.00",
    )
    with pytest.raises(Exception, match="available_time"):
        validate_market_row("ohlcv", bad_early)

    # 2. high < low 非法逻辑被拒绝
    bad_hl = _ohlcv_row(
        event_time=t0,
        close_time=t1,
        available_time=t1,
        received_time=t1,
        close="90500.00",
    )
    bad_hl["high"] = "89000.00"
    with pytest.raises(Exception, match="高低关系非法"):
        validate_market_row("ohlcv", bad_hl)


def test_p2_1_funding_and_spread_contracts():
    t0 = datetime(2026, 12, 1, 8, 0, 0, tzinfo=timezone.utc)
    fr = validate_market_row(
        "funding_rate",
        {
            "source": "binance_fapi",
            "exchange": "binance",
            "market_type": "perp",
            "symbol": "BTCUSDT",
            "data_type": "funding_rate",
            "timeframe": "8h",
            "event_time": t0,
            "available_time": t0,
            "received_time": t0,
            "data_version": "v1",
            "funding_rate": "0.0001",
            "rate_kind": "PREDICTED",
        },
    )
    assert fr["rate_kind"] == "PREDICTED"
    assert fr["data_version_num"] == 1

    with pytest.raises(Exception, match="买卖价差非法"):
        validate_market_row(
            "spread",
            {
                "source": "binance_ws",
                "exchange": "binance",
                "market_type": "spot",
                "symbol": "BTCUSDT",
                "data_type": "spread",
                "timeframe": "1m",
                "event_time": t0,
                "available_time": t0,
                "received_time": t0,
                "data_version": "v1",
                "bid_price": "90000",
                "ask_price": "89999",
            },
        )


def test_p2_1_point_in_time_prevents_future_revisions_and_solves_v2_vs_v10(tmp_path: Path):
    store = DuckDBParquetStore(tmp_path / "pit.duckdb", tmp_path / "parquet")
    t_open = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_close = datetime(2026, 12, 1, 1, 0, 0, tzinfo=timezone.utc)

    # 同一根 00:00-01:00 K 线的三次版本发布：
    # v1 在 01:00:05 到达；v2 在 01:05:00 修订；v10 在 02:00:00 修订
    r_v1 = _ohlcv_row(
        event_time=t_open,
        close_time=t_close,
        available_time=t_close + timedelta(seconds=5),
        received_time=t_close + timedelta(seconds=5),
        close="90000.00",
        data_version="v1",
    )
    r_v2 = _ohlcv_row(
        event_time=t_open,
        close_time=t_close,
        available_time=t_close + timedelta(minutes=5),
        received_time=t_close + timedelta(minutes=5),
        close="90100.00",
        data_version="v2",
    )
    r_v10 = _ohlcv_row(
        event_time=t_open,
        close_time=t_close,
        available_time=t_close + timedelta(hours=1),
        received_time=t_close + timedelta(hours=1),
        close="90500.00",
        data_version="v10",
    )

    store.append_market_data_batch(
        exchange="binance",
        market_type="spot",
        symbol="BTCUSDT",
        data_type="ohlcv",
        timeframe="1h",
        rows=[r_v1, r_v2, r_v10],
        strict_schema=True,
    )

    def pit(dt: datetime):
        return store.query_point_in_time(
            exchange="binance",
            market_type="spot",
            symbol="BTCUSDT",
            data_type="ohlcv",
            timeframe="1h",
            decision_time=dt,
            actor_role=ActorRole.HUNTER_AGENT,
            data_zone=DataZone.HISTORICAL_RESEARCH,
        )

    # 1. 00:59:59 尚未收盘 -> 空（禁止未来数据）
    assert pit(t_close - timedelta(seconds=1)) == []
    # 2. 01:01:00 仅 v1 已到达 -> 返回 90000.00
    res_1 = pit(t_close + timedelta(minutes=1))
    assert len(res_1) == 1 and res_1[0]["close"] == "90000.00000000"
    # 3. 01:10:00 v2 已到达，v10 尚未到达 -> 返回 90100.00
    res_2 = pit(t_close + timedelta(minutes=10))
    assert len(res_2) == 1 and res_2[0]["close"] == "90100.00000000"
    # 4. 02:05:00 v10 已到达 -> 返回 v10 (90500.00)，正确胜过 "v2"
    res_10 = pit(t_close + timedelta(hours=1, minutes=5))
    assert len(res_10) == 1 and res_10[0]["close"] == "90500.00000000"
    assert res_10[0]["data_version"] == "v10"

    # 5. 模式一 query_latest 始终返回最新 v10
    latest = store.query_latest(
        exchange="binance",
        market_type="spot",
        symbol="BTCUSDT",
        data_type="ohlcv",
        timeframe="1h",
    )
    assert len(latest) == 1 and latest[0]["data_version"] == "v10"


def test_p2_1_unfinalized_bars_and_holdout_zone_enforced(tmp_path: Path):
    store = DuckDBParquetStore(tmp_path / "pit2.duckdb", tmp_path / "parquet")
    t_open = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_close = datetime(2026, 12, 1, 1, 0, 0, tzinfo=timezone.utc)

    unfinal = _ohlcv_row(
        event_time=t_open,
        close_time=t_close,
        available_time=t_close,
        received_time=t_close,
        close="90000.00",
        data_version="v1",
        is_final=False,
    )
    store.append_market_data_batch(
        exchange="binance",
        market_type="spot",
        symbol="BTCUSDT",
        data_type="ohlcv",
        timeframe="1h",
        rows=[unfinal],
        strict_schema=True,
    )

    # 未完成 K 线默认不得进入研究查询
    res = store.query_point_in_time(
        exchange="binance",
        market_type="spot",
        symbol="BTCUSDT",
        data_type="ohlcv",
        timeframe="1h",
        decision_time=t_close + timedelta(minutes=5),
        actor_role=ActorRole.STRATEGIST_AGENT,
        data_zone=DataZone.HISTORICAL_RESEARCH,
    )
    assert res == []

    # 研究 Agent 或 AI Verifier 禁止直接查询 Sealed Holdout 原始数据
    for forbidden_role in (ActorRole.HUNTER_AGENT, ActorRole.VERIFIER_AGENT):
        with pytest.raises(SecurityViolationError):
            store.query_point_in_time(
                exchange="binance",
                market_type="spot",
                symbol="BTCUSDT",
                data_type="ohlcv",
                timeframe="1h",
                decision_time=t_close + timedelta(minutes=5),
                actor_role=forbidden_role,
                data_zone=DataZone.SEALED_HOLDOUT,
            )
