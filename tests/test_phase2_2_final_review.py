"""PHASE 2.2 FINAL REVIEW PATCH 专项回归测试 (R2-EX-01 ~ R2-EX-15)。"""

from __future__ import annotations

import shutil
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
from alembic import command
from alembic.config import Config

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole, DataZone, SecurityViolationError
from core.settings import AppSettings
from data.collectors.base import initialize_trusted_data_store
from data.collectors.binance import BinancePublicAdapter
from data.collectors.ingestion import MarketIngestionService
from data.contracts import DataConflictError, DataContractError
from data.service import PlatformDataService
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode
from scripts.probe_binance_public import run_probes


def _ms(dt: datetime) -> int:
    return int(dt.timestamp() * 1000)


def _kline(
    t0: datetime,
    close_px: str,
    *,
    quote_vol: str = "1000000.0",
    trades: int = 100,
) -> list:
    t1 = t0 + timedelta(hours=1)
    return [_ms(t0), "90000.0", "91000.0", "89500.0", close_px, "10.0", _ms(t1) - 1, quote_vol, trades, "0", "0", "0"]


def _setup_store(tmp_path: Path, name: str) -> DuckDBParquetStore:
    store = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(store, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return store


def _live_adapter(kline_payload: list, clock_dt: datetime, *, server_dt: datetime | None = None) -> BinancePublicAdapter:
    srv = server_dt or clock_dt

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path in {"/api/v3/time", "/fapi/v1/time"}:
            return httpx.Response(200, json={"serverTime": _ms(srv)})
        return httpx.Response(200, json=kline_payload)

    return BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: clock_dt)


def test_r2_ex_01_02_03_04_05_continuous_revisions_and_evidence_protection(tmp_path: Path):
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)

    # R2-EX-01: A -> B -> A 真实连续修订 (90300 -> 90450 -> 90300)
    store1 = _setup_store(tmp_path, "r2_ex01")
    ing1 = MarketIngestionService(store1)
    c1 = t_close + timedelta(seconds=5)
    c2 = t_close + timedelta(minutes=10)
    c3 = t_close + timedelta(minutes=20)

    r1 = ing1.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=_live_adapter([_kline(t0, "90300")], c1).fetch_ohlcv(symbol="BTCUSDT", market_type="spot", timeframe="1h", observation_mode="live"),
    )
    r2 = ing1.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=_live_adapter([_kline(t0, "90450")], c2).fetch_ohlcv(symbol="BTCUSDT", market_type="spot", timeframe="1h", observation_mode="live"),
    )
    r3 = ing1.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=_live_adapter([_kline(t0, "90300")], c3).fetch_ohlcv(symbol="BTCUSDT", market_type="spot", timeframe="1h", observation_mode="live"),
    )
    assert r1["assigned_versions"] == ["v1"]
    assert r2["assigned_versions"] == ["v2"]
    assert r3["assigned_versions"] == ["v3"]

    p_05 = store1.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_close + timedelta(minutes=5), actor_role=ActorRole.HUNTER_AGENT,
    )
    p_15 = store1.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_close + timedelta(minutes=15), actor_role=ActorRole.HUNTER_AGENT,
    )
    p_25 = store1.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_close + timedelta(minutes=25), actor_role=ActorRole.HUNTER_AGENT,
    )
    assert p_05[0]["close"] == "90300.00000000" and p_05[0]["data_version"] == "v1"
    assert p_15[0]["close"] == "90450.00000000" and p_15[0]["data_version"] == "v2"
    assert p_25[0]["close"] == "90300.00000000" and p_25[0]["data_version"] == "v3"

    # R2-EX-02: 连续重复状态 A -> A -> B -> B 仅产生 v1 与 v2
    store2 = _setup_store(tmp_path, "r2_ex02")
    ing2 = MarketIngestionService(store2)
    for idx, px in enumerate(["90300", "90300", "90450", "90450"], start=1):
        c_now = t_close + timedelta(minutes=idx * 2)
        res = ing2.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            records=_live_adapter([_kline(t0, px)], c_now).fetch_ohlcv(symbol="BTCUSDT", market_type="spot", timeframe="1h", observation_mode="live"),
        )
        expected_v = "v1" if px == "90300" else "v2"
        assert res["assigned_versions"] == [expected_v]

    # R2-EX-03: 先写较晚观察 (01:00:30) 再补更早观察 (01:00:05) -> 保留更早 received_time；反序异值拒绝
    store3 = _setup_store(tmp_path, "r2_ex03")
    ing3 = MarketIngestionService(store3)
    c_late = t_close + timedelta(seconds=30)
    c_early = t_close + timedelta(seconds=5)
    ing3.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=_live_adapter([_kline(t0, "90300")], c_late).fetch_ohlcv(symbol="BTCUSDT", market_type="spot", timeframe="1h", observation_mode="live"),
    )
    ing3.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=_live_adapter([_kline(t0, "90300")], c_early).fetch_ohlcv(symbol="BTCUSDT", market_type="spot", timeframe="1h", observation_mode="live"),
    )
    pit_early = store3.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_close + timedelta(seconds=10), actor_role=ActorRole.HUNTER_AGENT,
    )
    assert len(pit_early) == 1 and pit_early[0]["received_time"] == c_early and pit_early[0]["data_version"] == "v1"

    with pytest.raises(DataConflictError, match="反序导入冲突"):
        ing3.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            records=_live_adapter([_kline(t0, "90999")], t_close + timedelta(seconds=3)).fetch_ohlcv(
                symbol="BTCUSDT", market_type="spot", timeframe="1h", observation_mode="live"
            ),
        )

    # R2-EX-04: UNVERIFIED_FINAL_ONLY 先进入，后取得相同内容 OBSERVED_LIVE -> 不阻止真实观察进入 OBSERVED_AS_OF
    store4 = _setup_store(tmp_path, "r2_ex04")
    ing4 = MarketIngestionService(store4)
    hist_ad = BinancePublicAdapter(
        transport=httpx.MockTransport(lambda req: httpx.Response(200, json=[_kline(t0, "90300")])),
        clock_fn=lambda: t_close + timedelta(hours=3),
    )
    res_hist = ing4.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=hist_ad.fetch_ohlcv(symbol="BTCUSDT", market_type="spot", timeframe="1h", observation_mode="historical_backfill"),
    )
    assert res_hist["assigned_versions"] == ["v1"]
    assert store4.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_close + timedelta(hours=4), actor_role=ActorRole.HUNTER_AGENT,
    ) == []

    c_obs = t_close + timedelta(seconds=5)
    res_obs = ing4.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=_live_adapter([_kline(t0, "90300")], c_obs).fetch_ohlcv(symbol="BTCUSDT", market_type="spot", timeframe="1h", observation_mode="live"),
    )
    assert res_obs["assigned_versions"] == ["v2"]
    pit_obs = store4.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_close + timedelta(seconds=10), actor_role=ActorRole.HUNTER_AGENT,
    )
    assert len(pit_obs) == 1 and pit_obs[0]["data_version"] == "v2" and pit_obs[0]["availability_basis"] == "OBSERVED_LIVE"

    # R2-EX-05: 仅 quote_volume 或 trade_count 变化 -> 触发真实修订
    r_qv = ing1.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=_live_adapter([_kline(t0, "90300", quote_vol="2000000.0", trades=100)], c3 + timedelta(minutes=5)).fetch_ohlcv(
            symbol="BTCUSDT", market_type="spot", timeframe="1h", observation_mode="live"
        ),
    )
    r_tc = ing1.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=_live_adapter([_kline(t0, "90300", quote_vol="2000000.0", trades=101)], c3 + timedelta(minutes=10)).fetch_ohlcv(
            symbol="BTCUSDT", market_type="spot", timeframe="1h", observation_mode="live"
        ),
    )
    assert r_qv["assigned_versions"] == ["v4"]
    assert r_tc["assigned_versions"] == ["v5"]


def test_r2_ex_06_funding_repeated_indicative_restore_old_value(tmp_path: Path):
    store = _setup_store(tmp_path, "r2_ex06")
    ing = MarketIngestionService(store)
    t_next = datetime(2026, 12, 1, 8, 0, 0, tzinfo=timezone.utc)
    t_base = datetime(2026, 12, 1, 4, 0, 0, tzinfo=timezone.utc)

    for idx, (rate, exp_v) in enumerate([("0.00025", "v1"), ("0.00031", "v2"), ("0.00025", "v3")], start=1):
        obs_t = t_base + timedelta(minutes=idx * 10)
        ad = BinancePublicAdapter(
            transport=httpx.MockTransport(
                lambda req, r=rate, ot=obs_t: httpx.Response(
                    200, json={"symbol": "BTCUSDT", "lastFundingRate": r, "nextFundingTime": _ms(t_next), "time": _ms(ot)}
                )
            ),
            clock_fn=lambda ot=obs_t: ot,
        )
        from data.derivatives import FundingScheduleRecord, FundingScheduleResolver
        resolver_8h = FundingScheduleResolver([
            FundingScheduleRecord("binance", "BTCUSDT", 8, datetime(2025, 1, 1, tzinfo=timezone.utc), None, "official_fixture", obs_t, "sv8")
        ])
        resolver_8h.persist_to_index_store(store.index_store)
        snap = ad.fetch_current_funding_snapshot(symbol="BTCUSDT", schedule_resolver=resolver_8h)
        res = ing.ingest_records(
            exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h",
            records=[snap],
        )
        assert res["assigned_versions"] == [exp_v]


def test_r2_ex_07_08_live_clock_skew_expiry_and_failure():
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)

    # A. 当地 01:00:02，交易所 00:59:59 (偏差 -3s <= 5s 容忍) -> 仍不得提前确认收盘
    local_a = t_close + timedelta(seconds=2)
    srv_a = t_close - timedelta(seconds=1)
    ad_a = _live_adapter([_kline(t0, "90000")], local_a, server_dt=srv_a)
    assert ad_a.fetch_ohlcv(symbol="BTCUSDT", market_type="spot", timeframe="1h", observation_mode="live")[0]["is_final"] is False

    # B. 本地慢于交易所 (本地 01:00:01, 交易所 01:00:04, 偏差 +3s <= 5s) -> 安全窗口已过，可确认完成
    local_b = t_close + timedelta(seconds=1)
    srv_b = t_close + timedelta(seconds=4)
    ad_b = _live_adapter([_kline(t0, "90000")], local_b, server_dt=srv_b)
    assert ad_b.fetch_ohlcv(symbol="BTCUSDT", market_type="spot", timeframe="1h", observation_mode="live")[0]["is_final"] is True

    # F. 安全窗口结束后重新确认 (本地 01:00:05, 交易所 01:00:03 >= 01:00:02) -> is_final=True
    local_f = t_close + timedelta(seconds=5)
    srv_f = t_close + timedelta(seconds=3)
    ad_f = _live_adapter([_kline(t0, "90000")], local_f, server_dt=srv_f)
    assert ad_f.fetch_ohlcv(symbol="BTCUSDT", market_type="spot", timeframe="1h", observation_mode="live")[0]["is_final"] is True

    # R2-EX-08: 时钟参考过期且接口不可用 -> 保守保持 is_final=False
    now_ref = [t_close + timedelta(seconds=10)]
    fail_time = [False]

    def handler_exp(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/api/v3/time":
            if fail_time[0]:
                return httpx.Response(503)
            return httpx.Response(200, json={"serverTime": _ms(now_ref[0])})
        return httpx.Response(200, json=[_kline(t0, "90000")])

    ad_exp = BinancePublicAdapter(
        transport=httpx.MockTransport(handler_exp),
        clock_ttl_seconds=10.0,
        max_retries=0,
        clock_fn=lambda: now_ref[0],
    )
    assert ad_exp.fetch_ohlcv(symbol="BTCUSDT", market_type="spot", timeframe="1h", observation_mode="live")[0]["is_final"] is True
    # 超过 TTL 后时钟接口返回 503 -> 不得错误确认完成
    now_ref[0] = now_ref[0] + timedelta(seconds=20)
    fail_time[0] = True
    assert ad_exp.fetch_ohlcv(symbol="BTCUSDT", market_type="spot", timeframe="1h", observation_mode="live")[0]["is_final"] is False


def test_r2_ex_09_10_11_funding_unknown_change_and_runtime_non8h(tmp_path: Path):
    t1 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)

    # R2-EX-09: 单条记录周期未知 -> unknown / UNKNOWN，绝不回退 8h
    ad_single = BinancePublicAdapter(
        transport=httpx.MockTransport(
            lambda req: httpx.Response(200, json=[{"symbol": "ETHUSDT", "fundingTime": _ms(t1), "fundingRate": "0.0001"}])
        ),
        clock_fn=lambda: t1 + timedelta(minutes=5),
    )
    res_single = ad_single.fetch_funding_rate_history(symbol="ETHUSDT")
    assert res_single[0]["timeframe"] == "unknown"
    assert res_single[0]["funding_interval_hours"] is None
    assert res_single[0]["funding_interval_status"] == "UNKNOWN"

    # R2-EX-10: 历史周期变化 (8h -> 4h) 或缺口 -> 标记 UNKNOWN，不支持周期 2h 拒绝
    t2 = t1 + timedelta(hours=8)
    t3 = t2 + timedelta(hours=4)
    ad_chg = BinancePublicAdapter(
        transport=httpx.MockTransport(
            lambda req: httpx.Response(
                200,
                json=[
                    {"symbol": "ETHUSDT", "fundingTime": _ms(t1), "fundingRate": "0.0001"},
                    {"symbol": "ETHUSDT", "fundingTime": _ms(t2), "fundingRate": "0.0002"},
                    {"symbol": "ETHUSDT", "fundingTime": _ms(t3), "fundingRate": "0.0003"},
                ],
            )
        ),
        clock_fn=lambda: t3 + timedelta(minutes=5),
    )
    res_chg = ad_chg.fetch_funding_rate_history(symbol="ETHUSDT")
    assert all(r["timeframe"] == "unknown" and r["funding_interval_status"] == "UNKNOWN" for r in res_chg)
    with pytest.raises(DataContractError, match="不支持的资金费用结算周期"):
        ad_chg.fetch_funding_rate_history(symbol="ETHUSDT", funding_interval_hours=2)

    # R2-EX-11: 通过正式 PlatformDataService 初始化后直接读取 4h Funding（无需手动注册 Fixture）
    db_url = f"sqlite+pysqlite:///{tmp_path / 'ex11.db'}"
    cfg = Config("alembic.ini")
    cfg.set_main_option("sqlalchemy.url", db_url)
    command.upgrade(cfg, "head")
    cfg_dir = tmp_path / "cfg"
    shutil.copytree("./config", cfg_dir)
    settings = AppSettings(
        trading_mode="paper", database_url=db_url,
        duckdb_path=tmp_path / "ex11.duckdb", parquet_root=tmp_path / "pq_ex11",
        log_dir=tmp_path / "logs", config_dir=cfg_dir, admin_api_token="test_token_1234567890",
    )
    svc = PlatformDataService.initialize_from_runtime(settings, actor_role=ActorRole.SYSTEM_CORE)
    t_next = t1 + timedelta(hours=4)
    ad_4h = BinancePublicAdapter(
        transport=httpx.MockTransport(
            lambda req: httpx.Response(200, json={"symbol": "ETHUSDT", "lastFundingRate": "0.00025", "nextFundingTime": _ms(t_next), "time": _ms(t1)})
        ),
        clock_fn=lambda: t1 + timedelta(minutes=1),
    )
    from data.derivatives import FundingScheduleRecord, FundingScheduleResolver
    resolver_4h = FundingScheduleResolver([
        FundingScheduleRecord("binance", "ETHUSDT", 4, datetime(2025, 1, 1, tzinfo=timezone.utc), None, "official_fixture", t1, "sv4")
    ])
    snap_4h = ad_4h.fetch_current_funding_snapshot(symbol="ETHUSDT", schedule_resolver=resolver_4h)
    svc._store.append_market_data_batch(
        exchange="binance", market_type="perp", symbol="ETHUSDT", data_type="funding_rate", timeframe="4h", rows=[snap_4h]
    )
    got = svc.query_point_in_time(
        exchange="binance", market_type="perp", symbol="ETHUSDT", data_type="funding_rate", timeframe="4h",
        decision_time=t1 + timedelta(minutes=5), actor_role=ActorRole.HUNTER_AGENT,
    )
    assert len(got) == 1 and got[0]["timeframe"] == "4h" and got[0]["funding_interval_status"] == "CONFIRMED"


def test_r2_ex_12_13_query_matrix_and_access_boundaries(tmp_path: Path):
    store = _setup_store(tmp_path, "r2_ex12")
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)

    def _mk_row(ver: str, basis: str, close_px: str, src_pub: datetime | None = None, lat_ver: str | None = None) -> dict:
        return {
            "source": "test", "exchange": "binance", "market_type": "spot", "symbol": "BTCUSDT",
            "data_type": "ohlcv", "timeframe": "1h", "event_time": t0, "open_time": t0, "close_time": t_close,
            "available_time": t_close + timedelta(seconds=5), "received_time": t_close + timedelta(seconds=5),
            "data_version": ver, "is_final": True, "open": "90000", "high": "91000", "low": "89000",
            "close": close_px, "volume": "10", "availability_basis": basis,
            "source_publish_time": src_pub, "latency_model_version": lat_ver,
        }

    # 写入估算模型记录与未验证终值记录 -> query_latest / OBSERVED_AS_OF / MARKET_AS_OF 均必须隔离拒绝
    store.append_market_data_batch(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        rows=[
            _mk_row("v1", "ESTIMATED_CONSERVATIVE_MODEL", "90100", lat_ver="lat_v1"),
            _mk_row("v2", "UNVERIFIED_FINAL_ONLY", "90200"),
        ],
    )
    assert store.query_latest(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        actor_role=ActorRole.RISK_ENGINE,
    ) == []
    assert store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_close + timedelta(minutes=1), actor_role=ActorRole.HUNTER_AGENT,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
    ) == []
    assert store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_close + timedelta(minutes=1), actor_role=ActorRole.HUNTER_AGENT,
        query_mode=PITQueryMode.MARKET_AS_OF,
    ) == []
    with pytest.raises(NotImplementedError, match="尚未开放"):
        store.query_point_in_time(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            decision_time=t_close + timedelta(minutes=1), actor_role=ActorRole.HUNTER_AGENT,
            query_mode=PITQueryMode.EXPLORATORY_ESTIMATED,
        )

    # 写入真实可信历史重建与真实观察记录 -> 各回各模式
    store.append_market_data_batch(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        rows=[
            _mk_row("v3", "EXCHANGE_HISTORY_RECONSTRUCTED", "90300", src_pub=t_close + timedelta(seconds=2)),
            _mk_row("v4", "OBSERVED_LIVE", "90400"),
        ],
    )
    mkt = store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_close + timedelta(minutes=1), actor_role=ActorRole.HUNTER_AGENT,
        query_mode=PITQueryMode.MARKET_AS_OF,
    )
    obs = store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_close + timedelta(minutes=1), actor_role=ActorRole.HUNTER_AGENT,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
    )
    assert mkt[0]["close"] == "90300.00000000"
    assert obs[0]["close"] == "90400.00000000"

    # R2-EX-13: 未完成缓存受控访问（研究角色拒绝、运维返回独立副本）+ 分区身份校验
    ing = MarketIngestionService(store)
    ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_live_adapter([_kline(t0, "90111")], t0 + timedelta(minutes=10)).fetch_ohlcv(
            symbol="BTCUSDT", market_type="spot", timeframe="1h", observation_mode="live"
        )[0]],
    )
    with pytest.raises(SecurityViolationError, match="禁止读取未完成"):
        ing.get_unfinalized_snapshot(
            exchange="binance", market_type="spot", symbol="BTCUSDT", timeframe="1h",
            event_time=t0, actor_role=ActorRole.HUNTER_AGENT,
        )
    snap_copy = ing.get_unfinalized_snapshot(
        exchange="binance", market_type="spot", symbol="BTCUSDT", timeframe="1h",
        event_time=t0, actor_role=ActorRole.RISK_ENGINE,
    )
    assert snap_copy is not None
    snap_copy["close"] = "MUTATED"
    assert ing.get_unfinalized_snapshot(
        exchange="binance", market_type="spot", symbol="BTCUSDT", timeframe="1h",
        event_time=t0, actor_role=ActorRole.RISK_ENGINE,
    )["close"] == "90111.00000000"

    with pytest.raises(DataContractError, match="分区身份"):
        ing.ingest_records(
            exchange="binance", market_type="spot", symbol="ETHUSDT", data_type="ohlcv", timeframe="1h",
            records=[_mk_row("v1", "OBSERVED_LIVE", "90400")],
        )


def test_r2_ex_14_15_exchange_info_status_long_retry_after_and_empty_probe():
    # R2-EX-14: BREAK 状态 -> NOT_ELIGIBLE; NaN 精度 -> INCOMPLETE; 缺失指定 symbol -> MISSING / strict 拒绝
    payload = {
        "symbols": [
            {
                "symbol": "BTCUSDT", "status": "BREAK", "baseAsset": "BTC", "quoteAsset": "USDT",
                "filters": [
                    {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                    {"filterType": "LOT_SIZE", "stepSize": "0.0001", "minQty": "0.0001"},
                    {"filterType": "NOTIONAL", "minNotional": "5.0"},
                ],
            },
            {
                "symbol": "ETHUSDT", "status": "TRADING", "baseAsset": "ETH", "quoteAsset": "USDT",
                "filters": [
                    {"filterType": "PRICE_FILTER", "tickSize": "NaN"},
                    {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                    {"filterType": "NOTIONAL", "minNotional": "5.0"},
                ],
            },
        ]
    }
    ad_info = BinancePublicAdapter(transport=httpx.MockTransport(lambda req: httpx.Response(200, json=payload)))
    items = ad_info.fetch_exchange_info(market_type="spot", symbols=["BTCUSDT", "ETHUSDT", "SOLUSDT"], strict=False)
    by_sym = {x["symbol"]: x for x in items}
    assert by_sym["BTCUSDT"]["eligibility_status"] == "NOT_ELIGIBLE"
    assert by_sym["ETHUSDT"]["eligibility_status"] == "INCOMPLETE"
    assert by_sym["SOLUSDT"]["eligibility_status"] == "MISSING"
    with pytest.raises(DataContractError, match="SOLUSDT"):
        ad_info.fetch_exchange_info(market_type="spot", symbols=["SOLUSDT"], strict=True)

    # R2-EX-15: 超长 Retry-After 不阻塞 sleep 立即进冷却；空响应探测返回非零退出码
    slept: list[float] = []
    ad_rl = BinancePublicAdapter(
        transport=httpx.MockTransport(lambda req: httpx.Response(429, headers={"Retry-After": "120"})),
        max_retry_wait_seconds=30.0,
        sleep_fn=lambda s: slept.append(s),
    )
    from data.collectors.base import ExchangeRateLimitError
    with pytest.raises(ExchangeRateLimitError, match="非阻塞冷却"):
        ad_rl.fetch_spread(symbol="BTCUSDT", market_type="spot")
    assert slept == [] and ad_rl.cooldown_until is not None

    # 空响应探测脚本返回非零退出码
    t_now = datetime(2026, 12, 1, 1, 0, 0, tzinfo=timezone.utc)
    def empty_probe_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path in {"/api/v3/time", "/fapi/v1/time"}:
            return httpx.Response(200, json={"serverTime": _ms(t_now)})
        if req.url.path in {"/api/v3/klines", "/fapi/v1/klines", "/fapi/v1/fundingRate"}:
            return httpx.Response(200, json=[])  # 空数组
        if req.url.path.endswith("bookTicker"):
            return httpx.Response(200, json={"symbol": "BTCUSDT", "bidPrice": "90000", "askPrice": "90001"})
        if req.url.path == "/fapi/v1/premiumIndex":
            return httpx.Response(200, json={"symbol": "BTCUSDT", "lastFundingRate": "0.0001", "time": _ms(t_now)})
        return httpx.Response(200, json={"symbols": []})

    ad_empty = BinancePublicAdapter(transport=httpx.MockTransport(empty_probe_handler), clock_fn=lambda: t_now)
    exit_code, report = run_probes(ad_empty)
    assert exit_code == 1
    assert report["overall_status"] == "FAILED"
    assert report["probes"][0]["expected_result_valid"] is False
