"""PHASE 2.2 交易所公开行情适配器、限流退避、安全边界与 TD-P2-01 初始化测试。"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import httpx
import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole, DataZone, SecurityViolationError
from data.collectors.base import (
    ExchangeAdapterError,
    ExchangeRateLimitError,
    initialize_trusted_data_store,
)
from data.collectors.binance import BinancePublicAdapter, create_public_exchange_adapter
from data.storage.duckdb_store import DuckDBParquetStore


def _ms(dt: datetime) -> int:
    return int(dt.timestamp() * 1000)


def test_p2_2_security_no_api_keys_and_reserved_exchanges():
    with pytest.raises(SecurityViolationError, match="严禁传入"):
        BinancePublicAdapter(api_key="real_key_forbidden")

    with pytest.raises(SecurityViolationError, match="交易所密钥"):
        create_public_exchange_adapter("binance", api_secret="secret")

    for ex in ("okx", "bybit", "hyperliquid"):
        with pytest.raises(NotImplementedError, match="预留接口"):
            create_public_exchange_adapter(ex)


def test_p2_2_binance_spot_and_perp_ohlcv_final_and_unfinalized_to_pit_store(tmp_path: Path):
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    # 模拟当前系统时间为 01:30:00 UTC -> 第一根(00:00-01:00)已收盘，第二根(01:00-02:00)未收盘
    now_clock = t1 + timedelta(minutes=30)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path in {"/api/v3/time", "/fapi/v1/time"}:
            return httpx.Response(200, json={"serverTime": _ms(now_clock)})
        if request.url.path in {"/api/v3/klines", "/fapi/v1/klines"}:
            payload = [
                [_ms(t0), "90000.0", "91000.0", "89500.0", "90500.0", "120.5", _ms(t1) - 1, "10900000.0", 450, "0", "0", "0"],
                [_ms(t1), "90500.0", "90800.0", "90100.0", "90600.0", "45.0", _ms(t1 + timedelta(hours=1)) - 1, "4070000.0", 120, "0", "0", "0"],
            ]
            return httpx.Response(200, json=payload)
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    adapter = BinancePublicAdapter(transport=transport, clock_fn=lambda: now_clock)

    spot_rows = adapter.fetch_ohlcv(symbol="BTCUSDT", market_type="spot", timeframe="1h", observation_mode="live")
    perp_rows = adapter.fetch_ohlcv(symbol="BTCUSDT", market_type="perp", timeframe="1h", observation_mode="live")
    assert len(spot_rows) == 2 and len(perp_rows) == 2
    assert spot_rows[0]["is_final"] is True
    assert spot_rows[1]["is_final"] is False
    assert spot_rows[0]["availability_basis"] == "OBSERVED_LIVE"

    # 通过 TD-P2-01 受控初始化并写入 Store，验证 PIT 只返回已完成的第一根 K 线
    store = DuckDBParquetStore(tmp_path / "p2_2.duckdb", tmp_path / "pq_p2_2")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(store, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)

    store.append_market_data_batch(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        rows=spot_rows,
    )
    pit_res = store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=now_clock, actor_role=ActorRole.HUNTER_AGENT,
    )
    assert len(pit_res) == 1
    assert pit_res[0]["event_time"] == t0
    assert pit_res[0]["close"] == "90500.00000000"


def test_p2_2_funding_rate_spread_and_exchange_info(tmp_path: Path):
    t_settle = datetime(2026, 12, 1, 8, 0, 0, tzinfo=timezone.utc)
    now_clock = t_settle + timedelta(hours=1)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/fapi/v1/fundingRate":
            return httpx.Response(200, json=[{"symbol": "BTCUSDT", "fundingTime": _ms(t_settle), "fundingRate": "0.00015"}])
        if request.url.path == "/fapi/v1/premiumIndex":
            return httpx.Response(200, json={"symbol": "BTCUSDT", "lastFundingRate": "0.00012", "nextFundingTime": _ms(t_settle + timedelta(hours=8))})
        if request.url.path == "/api/v3/ticker/bookTicker":
            return httpx.Response(200, json={"symbol": "BTCUSDT", "bidPrice": "90000.00", "askPrice": "90001.50"})
        if request.url.path == "/fapi/v1/exchangeInfo":
            return httpx.Response(
                200,
                json={
                    "symbols": [
                        {
                            "symbol": "BTCUSDT",
                            "status": "TRADING",
                            "baseAsset": "BTC",
                            "quoteAsset": "USDT",
                            "contractType": "PERPETUAL",
                            "filters": [
                                {"filterType": "PRICE_FILTER", "tickSize": "0.10"},
                                {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                                {"filterType": "MIN_NOTIONAL", "notional": "5"},
                            ],
                        }
                    ]
                },
            )
        return httpx.Response(404)

    adapter = BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: now_clock)

    fr_rows = adapter.fetch_funding_rate(symbol="BTCUSDT", include_predicted=True)
    assert len(fr_rows) == 2
    assert {r["rate_kind"] for r in fr_rows} == {"SETTLED", "INDICATIVE"}

    sp = adapter.fetch_spread(symbol="BTCUSDT", market_type="spot")
    assert sp["spread"] == "1.50000000"

    ex_info = adapter.fetch_exchange_info(market_type="perp", symbols=["BTCUSDT"])
    assert len(ex_info) == 1
    assert ex_info[0]["tick_size"] == Decimal("0.10")
    assert ex_info[0]["min_notional"] == Decimal("5")


def test_p2_2_rate_limit_retry_and_exhausted_error():
    calls = {"n": 0}
    sleeps: list[float] = []

    def handler_retry(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            return httpx.Response(429, headers={"Retry-After": "0.1"})
        return httpx.Response(200, json={"symbol": "BTCUSDT", "bidPrice": "90000", "askPrice": "90001"})

    adapter = BinancePublicAdapter(
        transport=httpx.MockTransport(handler_retry),
        max_retries=2,
        sleep_fn=lambda s: sleeps.append(s),
    )
    sp = adapter.fetch_spread(symbol="BTCUSDT", market_type="spot")
    assert sp["bid_price"] == "90000.00000000"
    assert sleeps == [0.1]

    # 超出最大重试次数 -> 抛 ExchangeRateLimitError
    adapter_fail = BinancePublicAdapter(
        transport=httpx.MockTransport(lambda req: httpx.Response(429)),
        max_retries=1,
        backoff_base_seconds=0.01,
        sleep_fn=lambda s: None,
    )
    with pytest.raises(ExchangeRateLimitError, match="限流"):
        adapter_fail.fetch_spread(symbol="BTCUSDT", market_type="spot")

    # 5xx 服务端异常 -> 抛 ExchangeAdapterError
    adapter_500 = BinancePublicAdapter(
        transport=httpx.MockTransport(lambda req: httpx.Response(503)),
        max_retries=1,
        backoff_base_seconds=0.01,
        sleep_fn=lambda s: None,
    )
    with pytest.raises(ExchangeAdapterError, match="服务端异常"):
        adapter_500.fetch_spread(symbol="BTCUSDT", market_type="spot")


def test_td_p2_01_trusted_data_store_initialization_and_freeze(tmp_path: Path):
    store = DuckDBParquetStore(tmp_path / "td.duckdb", tmp_path / "pq_td")
    cfg = load_and_validate_config_dir(Path("./config"))

    with pytest.raises(SecurityViolationError, match="无权初始化"):
        initialize_trusted_data_store(store, config=cfg, actor_role=ActorRole.HUNTER_AGENT)

    initialize_trusted_data_store(store, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    # 冻结后禁止任何再注册
    with pytest.raises(SecurityViolationError, match="已冻结为只读"):
        store.register_resource_zone(
            exchange="binance", market_type="spot", symbol="DOGEUSDT", data_type="ohlcv", timeframe="1h",
            zone=DataZone.HISTORICAL_RESEARCH, actor_role=ActorRole.SYSTEM_CORE,
        )
