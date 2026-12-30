"""PHASE 2.2 FINAL PIT REPLAY PATCH 回归测试 (R3-EX-01 ~ R3-EX-06)。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole
from data.collectors.base import initialize_trusted_data_store
from data.collectors.binance import BinancePublicAdapter
from data.collectors.ingestion import MarketIngestionService
from data.contracts import DataConflictError
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode


def _ms(dt: datetime) -> int:
    return int(dt.timestamp() * 1000)


def _kline(t0: datetime, close_px: str) -> list:
    t1 = t0 + timedelta(hours=1)
    return [_ms(t0), "90000.0", "91000.0", "89500.0", close_px, "10.0", _ms(t1) - 1, "1000000.0", 100, "0", "0", "0"]


def _setup_store(tmp_path: Path, name: str) -> DuckDBParquetStore:
    store = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(store, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return store


def _live_rec(t0: datetime, close_px: str, rx_dt: datetime) -> dict:
    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path in {"/api/v3/time", "/fapi/v1/time"}:
            return httpx.Response(200, json={"serverTime": _ms(rx_dt)})
        return httpx.Response(200, json=[_kline(t0, close_px)])

    ad = BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: rx_dt)
    return ad.fetch_ohlcv(symbol="BTCUSDT", market_type="spot", timeframe="1h", observation_mode="live")[0]


def _assert_aba_pit(store: DuckDBParquetStore, t_close: datetime) -> None:
    p_05 = store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_close + timedelta(minutes=5), actor_role=ActorRole.HUNTER_AGENT,
    )
    p_15 = store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_close + timedelta(minutes=15), actor_role=ActorRole.HUNTER_AGENT,
    )
    p_25 = store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_close + timedelta(minutes=25), actor_role=ActorRole.HUNTER_AGENT,
    )
    assert len(p_05) == 1 and p_05[0]["data_version"] == "v1" and p_05[0]["close"] == "90300.00000000"
    assert len(p_15) == 1 and p_15[0]["data_version"] == "v2" and p_15[0]["close"] == "90450.00000000"
    assert len(p_25) == 1 and p_25[0]["data_version"] == "v3" and p_25[0]["close"] == "90300.00000000"


def test_r3_ex_01_replay_a1_after_aba_preserves_all_pit_versions(tmp_path: Path):
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)
    store = _setup_store(tmp_path, "r3_ex01")
    ing = MarketIngestionService(store)

    a1 = _live_rec(t0, "90300", t_close + timedelta(seconds=5))
    b1 = _live_rec(t0, "90450", t_close + timedelta(minutes=10))
    a2 = _live_rec(t0, "90300", t_close + timedelta(minutes=20))

    assert ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h", records=[a1]
    )["assigned_versions"] == ["v1"]
    assert ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h", records=[b1]
    )["assigned_versions"] == ["v2"]
    assert ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h", records=[a2]
    )["assigned_versions"] == ["v3"]
    _assert_aba_pit(store, t_close)

    # 重放最初 A1 的原始观察记录（保留其原始 received_time=01:00:05）
    rep = ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h", records=[dict(a1)]
    )
    assert rep["written_paths"] == []
    assert rep["assigned_versions"] == ["v1"]
    _assert_aba_pit(store, t_close)


def test_r3_ex_02_reload_from_parquet_and_replay_full_batch_idempotent(tmp_path: Path):
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)
    store = _setup_store(tmp_path, "r3_ex02")

    a1 = _live_rec(t0, "90300", t_close + timedelta(seconds=5))
    b1 = _live_rec(t0, "90450", t_close + timedelta(minutes=10))
    a2 = _live_rec(t0, "90300", t_close + timedelta(minutes=20))

    ing1 = MarketIngestionService(store)
    res1 = ing1.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[a1, b1, a2],
    )
    assert res1["assigned_versions"] == ["v1", "v2", "v3"]

    # 重新创建 MarketIngestionService，从 Parquet 重新加载版本状态后完整重放
    ing2 = MarketIngestionService(store)
    res2 = ing2.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[dict(a1), dict(b1), dict(a2)],
    )
    assert res2["written_paths"] == []
    assert res2["assigned_versions"] == ["v1", "v2", "v3"]
    _assert_aba_pit(store, t_close)


def test_r3_ex_03_ambiguous_late_a_inside_b_interval_rejected(tmp_path: Path):
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)
    store = _setup_store(tmp_path, "r3_ex03")
    ing = MarketIngestionService(store)

    a1 = _live_rec(t0, "90300", t_close + timedelta(seconds=5))
    b1 = _live_rec(t0, "90450", t_close + timedelta(minutes=10))
    a2 = _live_rec(t0, "90300", t_close + timedelta(minutes=20))
    ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[a1, b1, a2],
    )

    # 在 B 状态区间 (01:12:00) 补入旧 A 内容 -> 无法可靠证明归属，必须拒绝
    late_a_in_b = _live_rec(t0, "90300", t_close + timedelta(minutes=12))
    with pytest.raises(DataConflictError):
        ing.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            records=[late_a_in_b],
        )
    _assert_aba_pit(store, t_close)


def test_r3_ex_04_single_version_earlier_observation_preserved(tmp_path: Path):
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)
    store = _setup_store(tmp_path, "r3_ex04")
    ing = MarketIngestionService(store)

    c_late = t_close + timedelta(seconds=30)
    c_early = t_close + timedelta(seconds=5)
    ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_live_rec(t0, "90300", c_late)],
    )
    ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_live_rec(t0, "90300", c_early)],
    )
    pit = store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_close + timedelta(seconds=10), actor_role=ActorRole.HUNTER_AGENT,
    )
    assert len(pit) == 1 and pit[0]["data_version"] == "v1" and pit[0]["received_time"] == c_early


def test_r3_ex_05_same_received_time_different_content_conflict_order_independent(tmp_path: Path):
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)
    rx = t_close + timedelta(seconds=5)
    rec_a = _live_rec(t0, "90300", rx)
    rec_b = _live_rec(t0, "90450", rx)

    store1 = _setup_store(tmp_path, "r3_ex05_ab")
    with pytest.raises(DataConflictError):
        MarketIngestionService(store1).ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            records=[rec_a, rec_b],
        )

    store2 = _setup_store(tmp_path, "r3_ex05_ba")
    with pytest.raises(DataConflictError):
        MarketIngestionService(store2).ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            records=[rec_b, rec_a],
        )


def test_r3_ex_06_same_ohlcv_different_availability_basis_independent(tmp_path: Path):
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)

    def _mk(basis: str, rx_dt: datetime, *, src_pub: datetime | None = None, lat_ver: str | None = None) -> dict:
        return {
            "source": "test", "exchange": "binance", "market_type": "spot", "symbol": "BTCUSDT",
            "data_type": "ohlcv", "timeframe": "1h", "event_time": t0, "open_time": t0, "close_time": t_close,
            "available_time": t_close + timedelta(seconds=5), "received_time": rx_dt,
            "data_version": "v1", "is_final": True, "open": "90000", "high": "91000", "low": "89000",
            "close": "90300", "volume": "10", "quote_volume": "1000000", "trade_count": 100,
            "availability_basis": basis, "source_publish_time": src_pub, "latency_model_version": lat_ver,
        }

    # 1. ESTIMATED 先进入，后取得真实 OBSERVED_LIVE -> OBSERVED_AS_OF 必须能读到
    store1 = _setup_store(tmp_path, "r3_ex06_est")
    ing1 = MarketIngestionService(store1)
    ing1.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_mk("ESTIMATED_CONSERVATIVE_MODEL", t_close + timedelta(seconds=5), lat_ver="lat_v1")],
    )
    ing1.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_mk("OBSERVED_LIVE", t_close + timedelta(seconds=6))],
    )
    obs1 = store1.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_close + timedelta(minutes=1), actor_role=ActorRole.HUNTER_AGENT,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
    )
    assert len(obs1) == 1 and obs1[0]["availability_basis"] == "OBSERVED_LIVE"

    # 2. OBSERVED_LIVE 先进入，后取得可信历史重建证据 -> 两种模式各自可读到对应证据
    store2 = _setup_store(tmp_path, "r3_ex06_rec")
    ing2 = MarketIngestionService(store2)
    ing2.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_mk("OBSERVED_LIVE", t_close + timedelta(seconds=5))],
    )
    ing2.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_mk("EXCHANGE_HISTORY_RECONSTRUCTED", t_close + timedelta(hours=2), src_pub=t_close + timedelta(seconds=2))],
    )
    obs2 = store2.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_close + timedelta(minutes=1), actor_role=ActorRole.HUNTER_AGENT,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
    )
    mkt2 = store2.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_close + timedelta(minutes=1), actor_role=ActorRole.HUNTER_AGENT,
        query_mode=PITQueryMode.MARKET_AS_OF,
    )
    assert len(obs2) == 1 and obs2[0]["availability_basis"] == "OBSERVED_LIVE"
    assert len(mkt2) == 1 and mkt2[0]["availability_basis"] == "EXCHANGE_HISTORY_RECONSTRUCTED"

    # 3. UNVERIFIED 先进入，后取得真实 OBSERVED_LIVE -> OBSERVED_AS_OF 必须能读到
    store3 = _setup_store(tmp_path, "r3_ex06_unv")
    ing3 = MarketIngestionService(store3)
    ing3.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_mk("UNVERIFIED_FINAL_ONLY", t_close + timedelta(hours=2))],
    )
    ing3.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_mk("OBSERVED_LIVE", t_close + timedelta(seconds=5))],
    )
    obs3 = store3.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_close + timedelta(minutes=1), actor_role=ActorRole.HUNTER_AGENT,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
    )
    assert len(obs3) == 1 and obs3[0]["availability_basis"] == "OBSERVED_LIVE"
