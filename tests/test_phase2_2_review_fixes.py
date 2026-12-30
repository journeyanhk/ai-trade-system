"""PHASE 2.2 独立审查整改全量回归测试：完整覆盖 EX-01 ~ EX-18（全部使用测试 Fixture）。"""

from __future__ import annotations

import shutil
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
from alembic import command
from alembic.config import Config

from core.models import ConfigSnapshot
from core.security import ActorRole, DataZone, SecurityViolationError
from core.settings import AppSettings
from data.collectors.base import ExchangeAdapterError, ExchangeRateLimitError
from data.collectors.binance import BinancePublicAdapter
from data.collectors.ingestion import MarketIngestionService
from data.contracts import AvailabilityBasis, DataContractError
from data.service import DataServiceUnavailableError, PlatformDataService
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode


def _ms(dt: datetime) -> int:
    return int(dt.timestamp() * 1000)


def _kline(open_t: datetime, close_px: str, span_ms: int = 3600_000, close_ms_override: int | None = None):
    open_ms = _ms(open_t)
    close_ms = close_ms_override if close_ms_override is not None else (open_ms + span_ms - 1)
    return [open_ms, "90000", "92000", "89000", close_px, "100.0", close_ms, "9000000", 200, "0", "0", "0"]


def _setup_store(tmp_path: Path, name: str) -> DuckDBParquetStore:
    store = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    store.register_resource_zone(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        zone=DataZone.HISTORICAL_RESEARCH, actor_role=ActorRole.SYSTEM_CORE,
    )
    store.register_resource_zone(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h",
        zone=DataZone.HISTORICAL_RESEARCH, actor_role=ActorRole.SYSTEM_CORE,
    )
    store.register_resource_zone(
        exchange="binance", market_type="perp", symbol="ETHUSDT", data_type="funding_rate", timeframe="4h",
        zone=DataZone.HISTORICAL_RESEARCH, actor_role=ActorRole.SYSTEM_CORE,
    )
    store.freeze_resource_registry()
    return store


def test_ex_01_02_historical_final_no_forged_publish_time_and_excluded_from_strict_pit(tmp_path: Path):
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)
    dl_time = t_close + timedelta(days=5)  # 5天后才通过 REST 回补下载

    adapter = BinancePublicAdapter(
        transport=httpx.MockTransport(lambda req: httpx.Response(200, json=[_kline(t0, "90500")])),
        clock_fn=lambda: dl_time,
    )
    rows = adapter.fetch_ohlcv(symbol="BTCUSDT", market_type="spot", timeframe="1h")
    assert len(rows) == 1
    r = rows[0]
    # EX-01: 不得伪造 source_publish_time 或 received_time
    assert r["availability_basis"] == AvailabilityBasis.UNVERIFIED_FINAL_ONLY.value
    assert r["source_publish_time"] is None
    assert r["received_time"] == dl_time

    # EX-02: 写入后不得进入严格 PIT (OBSERVED_AS_OF / MARKET_AS_OF) 也不得污染 query_latest
    store = _setup_store(tmp_path, "ex01_02")
    store.append_market_data_batch(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        rows=rows,
    )
    assert store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=dl_time + timedelta(hours=1), actor_role=ActorRole.HUNTER_AGENT,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
    ) == []
    assert store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=dl_time + timedelta(hours=1), actor_role=ActorRole.HUNTER_AGENT,
        query_mode=PITQueryMode.MARKET_AS_OF,
    ) == []
    assert store.query_latest(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        actor_role=ActorRole.RISK_ENGINE,
    ) == []


def test_ex_03_04_05_06_continuous_ingestion_and_revision_lifecycle(tmp_path: Path):
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)
    store = _setup_store(tmp_path, "ex03_06")
    ing = MarketIngestionService(store)

    # EX-04: 同一未完成 K 线盘中多次更新 -> 进入监控缓存，不写研究区
    for px, mins in [("90100", 20), ("90250", 40)]:
        clock = t0 + timedelta(minutes=mins)
        ad = BinancePublicAdapter(
            transport=httpx.MockTransport(
                lambda req, p=px, c=clock: (
                    httpx.Response(200, json={"serverTime": _ms(c)})
                    if req.url.path == "/api/v3/time"
                    else httpx.Response(200, json=[_kline(t0, p)])
                )
            ),
            clock_fn=lambda c=clock: c,
        )
        rows = ad.fetch_ohlcv(symbol="BTCUSDT", market_type="spot", timeframe="1h", observation_mode="live")
        assert rows[0]["is_final"] is False
        res = ing.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            records=rows,
        )
        assert res["unfinalized_updated"] == 1 and res["written_paths"] == []
        cached = ing.get_unfinalized_snapshot(
            exchange="binance", market_type="spot", symbol="BTCUSDT", timeframe="1h",
            event_time=t0, actor_role=ActorRole.SYSTEM_CORE,
        )
        assert cached is not None and cached["close"] == f"{px}.00000000"

    # EX-05: 收盘后转为正式完成 K 线 -> 清理监控缓存，正式版本 v1 落盘
    c_final = t_close + timedelta(seconds=5)
    ad_final = BinancePublicAdapter(
        transport=httpx.MockTransport(
            lambda req: (
                httpx.Response(200, json={"serverTime": _ms(c_final)})
                if req.url.path == "/api/v3/time"
                else httpx.Response(200, json=[_kline(t0, "90300")])
            )
        ),
        clock_fn=lambda: c_final,
    )
    rows_final = ad_final.fetch_ohlcv(symbol="BTCUSDT", market_type="spot", timeframe="1h", observation_mode="live")
    res_f = ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=rows_final,
    )
    assert res_f["assigned_versions"] == ["v1"]
    assert ing.get_unfinalized_snapshot(
        exchange="binance", market_type="spot", symbol="BTCUSDT", timeframe="1h",
        event_time=t0, actor_role=ActorRole.SYSTEM_CORE,
    ) is None

    # EX-03: 跨 2 分钟重复采集同一已完成 K 线 -> 幂等跳过，保持 v1 与首次 received_time=c_final
    c_dup = t_close + timedelta(minutes=3)
    ad_dup = BinancePublicAdapter(
        transport=httpx.MockTransport(
            lambda req: (
                httpx.Response(200, json={"serverTime": _ms(c_dup)})
                if req.url.path == "/api/v3/time"
                else httpx.Response(200, json=[_kline(t0, "90300")])
            )
        ),
        clock_fn=lambda: c_dup,
    )
    res_dup = ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=ad_dup.fetch_ohlcv(symbol="BTCUSDT", market_type="spot", timeframe="1h", observation_mode="live"),
    )
    assert res_dup["written_paths"] == [] and res_dup["assigned_versions"] == ["v1"]

    # EX-06: 正式完成 K 线发生真实历史修订 (90300 -> 90450) -> 自动分配 v2，保留 v1
    c_rev = t_close + timedelta(minutes=10)
    ad_rev = BinancePublicAdapter(
        transport=httpx.MockTransport(
            lambda req: (
                httpx.Response(200, json={"serverTime": _ms(c_rev)})
                if req.url.path == "/api/v3/time"
                else httpx.Response(200, json=[_kline(t0, "90450")])
            )
        ),
        clock_fn=lambda: c_rev,
    )
    res_rev = ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=ad_rev.fetch_ohlcv(symbol="BTCUSDT", market_type="spot", timeframe="1h", observation_mode="live"),
    )
    assert res_rev["assigned_versions"] == ["v2"]

    pit_v1 = store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=c_dup, actor_role=ActorRole.HUNTER_AGENT,
    )
    assert len(pit_v1) == 1 and pit_v1[0]["data_version"] == "v1" and pit_v1[0]["received_time"] == c_final

    pit_v2 = store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=c_rev, actor_role=ActorRole.HUNTER_AGENT,
    )
    assert len(pit_v2) == 1 and pit_v2[0]["data_version"] == "v2" and pit_v2[0]["close"] == "90450.00000000"


def test_ex_07_08_09_close_boundary_clock_skew_and_bad_close_time():
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)

    # EX-07: 请求在收盘前 (00:59:59) 发出，响应在收盘后 (01:00:02) 收到 -> 严禁确认为完成
    times = iter([
        t_close - timedelta(seconds=1),  # _get_valid_clock_state now
        t_close - timedelta(seconds=1),  # check_server_time req_start
        t_close - timedelta(seconds=1),  # check_server_time _get_json
        t_close - timedelta(seconds=1),  # check_server_time req_end
        t_close - timedelta(seconds=1),  # fetch_ohlcv req_start
        t_close - timedelta(seconds=1),  # fetch_ohlcv _get_json
        t_close + timedelta(seconds=2),  # fetch_ohlcv req_end
    ])
    ad_cross = BinancePublicAdapter(
        transport=httpx.MockTransport(
            lambda req: (
                httpx.Response(200, json={"serverTime": _ms(t_close + timedelta(seconds=2))})
                if req.url.path == "/api/v3/time"
                else httpx.Response(200, json=[_kline(t0, "90000")])
            )
        ),
        clock_fn=lambda: next(times),
    )
    rows_cross = ad_cross.fetch_ohlcv(
        symbol="BTCUSDT", market_type="spot", timeframe="1h",
        observation_mode="live",
    )
    assert rows_cross[0]["is_final"] is False

    # EX-08: 本地时钟与交易所服务器偏差超过 5 秒 -> 保守保持未完成
    server_t = t_close - timedelta(seconds=10)  # 服务器尚未收盘，但本地钟已到 t_close+1s
    local_t = t_close + timedelta(seconds=1)

    def handler_skew(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/api/v3/time":
            return httpx.Response(200, json={"serverTime": _ms(server_t)})
        return httpx.Response(200, json=[_kline(t0, "90000")])

    ad_skew = BinancePublicAdapter(
        transport=httpx.MockTransport(handler_skew),
        max_clock_skew_seconds=5.0,
        clock_fn=lambda: local_t,
    )
    rows_skew = ad_skew.fetch_ohlcv(
        symbol="BTCUSDT", market_type="spot", timeframe="1h",
        observation_mode="live", verify_clock_skew=True,
    )
    assert rows_skew[0]["is_final"] is False

    # EX-09: Binance 原始 closeTime 异常偏离周期边界 -> 抛 ExchangeAdapterError
    bad_k = _kline(t0, "90000", close_ms_override=_ms(t_close) + 5000)
    ad_bad = BinancePublicAdapter(
        transport=httpx.MockTransport(lambda req: httpx.Response(200, json=[bad_k])),
        clock_fn=lambda: t_close + timedelta(seconds=5),
    )
    with pytest.raises(ExchangeAdapterError, match="closeTime"):
        ad_bad.fetch_ohlcv(symbol="BTCUSDT", market_type="spot", timeframe="1h")


def test_ex_10_11_12_funding_history_isolation_repeated_indicative_and_4h_interval(tmp_path: Path):
    t1 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t2 = t1 + timedelta(hours=4)  # 4h 结算周期
    t_next = t2 + timedelta(hours=4)

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/fapi/v1/fundingRate":
            return httpx.Response(
                200,
                json=[
                    {"symbol": "ETHUSDT", "fundingTime": _ms(t1), "fundingRate": "0.0001"},
                    {"symbol": "ETHUSDT", "fundingTime": _ms(t2), "fundingRate": "0.0002"},
                ],
            )
        if req.url.path == "/fapi/v1/premiumIndex":
            return httpx.Response(
                200,
                json={
                    "symbol": "ETHUSDT",
                    "lastFundingRate": "0.00025",
                    "nextFundingTime": _ms(t_next),
                    "time": _ms(t2 + timedelta(minutes=30)),
                },
            )
        return httpx.Response(404)

    ad = BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: t2 + timedelta(minutes=30))

    # EX-10 & EX-12: 传入历史区间时绝不混入 INDICATIVE 快照；自动识别 4h 周期且不编造 next_funding_time
    hist = ad.fetch_funding_rate(symbol="ETHUSDT", start_time=t1, end_time=t2)
    assert len(hist) == 2
    assert all(r["rate_kind"] == "SETTLED" for r in hist)
    assert all(r["timeframe"] == "4h" and r["funding_interval_hours"] == 4 for r in hist)
    assert all(r["next_funding_time"] is None for r in hist)

    # EX-11: 同一结算目标 t_next 多次 INDICATIVE 观察（0.00025 -> 0.00031）均保留为 v1, v2
    store = _setup_store(tmp_path, "ex11")
    ing = MarketIngestionService(store)

    from data.derivatives import FundingScheduleRecord, FundingScheduleResolver
    resolver_4h = FundingScheduleResolver([
        FundingScheduleRecord("binance", "ETHUSDT", 4, datetime(2025, 1, 1, tzinfo=timezone.utc), None, "official_fixture", t2, "sv4")
    ])
    resolver_4h.persist_to_index_store(store.index_store)
    snap1 = ad.fetch_current_funding_snapshot(symbol="ETHUSDT", schedule_resolver=resolver_4h)
    assert snap1["rate_kind"] == "INDICATIVE" and snap1["source_field"] == "lastFundingRate"
    res1 = ing.ingest_records(
        exchange="binance", market_type="perp", symbol="ETHUSDT", data_type="funding_rate", timeframe="4h",
        records=[snap1],
    )
    assert res1["assigned_versions"] == ["v1"]

    ad2 = BinancePublicAdapter(
        transport=httpx.MockTransport(
            lambda req: httpx.Response(
                200,
                json={"symbol": "ETHUSDT", "lastFundingRate": "0.00031", "nextFundingTime": _ms(t_next), "time": _ms(t2 + timedelta(hours=1))},
            )
        ),
        clock_fn=lambda: t2 + timedelta(hours=1),
    )
    snap2 = ad2.fetch_current_funding_snapshot(symbol="ETHUSDT", schedule_resolver=resolver_4h)
    res2 = ing.ingest_records(
        exchange="binance", market_type="perp", symbol="ETHUSDT", data_type="funding_rate", timeframe="4h",
        records=[snap2],
    )
    assert res2["assigned_versions"] == ["v2"]

    pit = store.query_point_in_time(
        exchange="binance", market_type="perp", symbol="ETHUSDT", data_type="funding_rate", timeframe="4h",
        decision_time=t2 + timedelta(hours=2), actor_role=ActorRole.HUNTER_AGENT,
    )
    assert len(pit) == 1 and pit[0]["data_version"] == "v2" and pit[0]["funding_rate"] == "0.00031"


def test_ex_13_14_15_16_17_exchange_info_errors_cooldown_symbol_and_timeframe():
    # EX-13: 交易规则缺失不静默填 0.00000001/0，标 INCOMPLETE 且 strict=True 报错
    bad_info = {
        "symbols": [
            {
                "symbol": "BADUSDT",
                "status": "TRADING",
                "baseAsset": "BAD",
                "quoteAsset": "USDT",
                "contractType": "DELIVERY",
                "filters": [{"filterType": "PRICE_FILTER", "tickSize": "0.01"}],
            }
        ]
    }
    ad_info = BinancePublicAdapter(transport=httpx.MockTransport(lambda req: httpx.Response(200, json=bad_info)))
    parsed = ad_info.fetch_exchange_info(market_type="perp")
    assert parsed[0]["eligibility_status"] == "INCOMPLETE"
    assert "step_size" in parsed[0]["missing_fields"]
    assert "contract_type:DELIVERY" in parsed[0]["missing_fields"]
    with pytest.raises(DataContractError, match="交易规则不完整"):
        ad_info.fetch_exchange_info(market_type="perp", strict=True)

    # EX-14: HTTP 418 进入冷却不阻塞，429 异常 Retry-After 安全回退
    t_now = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    ad_418 = BinancePublicAdapter(
        transport=httpx.MockTransport(lambda req: httpx.Response(418, headers={"Retry-After": "120"})),
        clock_fn=lambda: t_now,
    )
    with pytest.raises(ExchangeRateLimitError, match="HTTP 418"):
        ad_418.fetch_spread(symbol="BTCUSDT", market_type="spot")
    assert ad_418.cooldown_until == t_now + timedelta(seconds=120)
    # 冷却期内直接拒绝
    with pytest.raises(ExchangeRateLimitError, match="冷却受限状态"):
        ad_418.fetch_spread(symbol="BTCUSDT", market_type="spot")

    # 429 非法 Retry-After 安全回退指数退避
    calls = {"n": 0}
    sleeps: list[float] = []

    def h429(req: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            return httpx.Response(429, headers={"Retry-After": "not_a_number"})
        return httpx.Response(200, json={"symbol": "BTCUSDT", "bidPrice": "90000", "askPrice": "90001"})

    ad_429 = BinancePublicAdapter(
        transport=httpx.MockTransport(h429),
        backoff_base_seconds=0.25,
        sleep_fn=lambda s: sleeps.append(s),
    )
    ad_429.fetch_spread(symbol="BTCUSDT", market_type="spot")
    assert sleeps == [0.25]

    # EX-15: 非法 JSON、API 错误对象、超时脱敏
    ad_json = BinancePublicAdapter(transport=httpx.MockTransport(lambda req: httpx.Response(200, text="<html>bad</html>")))
    with pytest.raises(ExchangeAdapterError, match="非法 JSON"):
        ad_json.fetch_spread(symbol="BTCUSDT", market_type="spot")

    ad_err = BinancePublicAdapter(
        transport=httpx.MockTransport(lambda req: httpx.Response(200, json={"code": -1121, "msg": "Invalid symbol."}))
    )
    with pytest.raises(ExchangeAdapterError, match="code=-1121"):
        ad_err.fetch_spread(symbol="BTCUSDT", market_type="spot")

    def raise_timeout(req: httpx.Request):
        raise httpx.ReadTimeout("timeout")

    ad_to = BinancePublicAdapter(
        transport=httpx.MockTransport(raise_timeout),
        proxy_url="http://secret_user:secret_pass@127.0.0.1:7897",
        max_retries=0,
    )
    with pytest.raises(ExchangeAdapterError) as exc_info:
        ad_to.fetch_spread(symbol="BTCUSDT", market_type="spot")
    assert "secret_pass" not in str(exc_info.value)
    assert "***:***" in str(exc_info.value)

    # EX-16: symbol 不一致拒绝
    ad_sym = BinancePublicAdapter(
        transport=httpx.MockTransport(
            lambda req: httpx.Response(200, json={"symbol": "ETHUSDT", "bidPrice": "3000", "askPrice": "3001"})
        )
    )
    with pytest.raises(ExchangeAdapterError, match="symbol"):
        ad_sym.fetch_spread(symbol="BTCUSDT", market_type="spot")

    # EX-17: 严禁将 1M 静默转为 1m
    with pytest.raises(DataContractError, match="大小写周期"):
        ad_sym.fetch_ohlcv(symbol="BTCUSDT", market_type="spot", timeframe="1M")


def test_ex_18_runtime_data_service_init_yaml_free_restart_and_degraded_rejection(tmp_path: Path):
    db_url = f"sqlite+pysqlite:///{tmp_path / 'ex18.db'}"
    cfg = Config("alembic.ini")
    cfg.set_main_option("sqlalchemy.url", db_url)
    command.upgrade(cfg, "head")

    cfg_dir = tmp_path / "cfg"
    shutil.copytree("./config", cfg_dir)
    settings = AppSettings(
        trading_mode="paper",
        database_url=db_url,
        duckdb_path=tmp_path / "ex18.duckdb",
        parquet_root=tmp_path / "pq_ex18",
        log_dir=tmp_path / "logs",
        config_dir=cfg_dir,
        admin_api_token="test_token_1234567890",
    )

    # 1. 首次启动初始化并冻结注册表
    svc1 = PlatformDataService.initialize_from_runtime(settings, actor_role=ActorRole.SYSTEM_CORE)
    assert svc1.config_version_id is not None
    with pytest.raises(SecurityViolationError, match="已冻结为只读"):
        svc1._store.register_resource_zone(
            exchange="binance", market_type="spot", symbol="DOGEUSDT", data_type="ohlcv", timeframe="1h",
            zone=DataZone.HISTORICAL_RESEARCH, actor_role=ActorRole.SYSTEM_CORE,
        )

    # 2. 删除本地 YAML 后正常重启仍能基于 DB ACTIVE 配置完成受控数据服务初始化
    shutil.rmtree(cfg_dir)
    svc2 = PlatformDataService.initialize_from_runtime(settings, actor_role=ActorRole.SYSTEM_CORE)
    assert svc2.config_version_id == svc1.config_version_id

    # 3. 数据库处于异常状态（缺少 ACTIVE 配置）时拒绝生成可用数据服务
    from core.database import DatabaseManager

    with DatabaseManager(db_url).session() as db:
        snap = db.query(ConfigSnapshot).filter(ConfigSnapshot.status == "ACTIVE").one()
        snap.status = "SUPERSEDED"

    with pytest.raises(DataServiceUnavailableError, match="RECOVERY_REQUIRED"):
        PlatformDataService.initialize_from_runtime(settings, actor_role=ActorRole.SYSTEM_CORE)
