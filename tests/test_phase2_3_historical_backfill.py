"""PHASE 2.3 历史行情下载、增量指纹索引 (TD-P2-03/04)、并发协调与恢复测试。"""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole, SecurityViolationError
from data.collectors.base import ExchangeRateLimitError, initialize_trusted_data_store
from data.collectors.binance import BinancePublicAdapter
from data.collectors.ingestion import MarketIngestionService
from data.collectors.rate_limiter import SharedWeightRateLimiter
from data.contracts import DataConflictError
from data.historical.downloader import BackfillCheckpointStore, HistoricalBackfillDownloader
from data.storage.duckdb_store import DuckDBParquetStore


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


def test_td_p2_04_observation_identity_conflict_after_earlier_evidence(tmp_path: Path):
    """TD-P2-04 强制验证：01:00:30 A -> 01:00:05 A -> 01:00:30 B 必须明确冲突，不得自动生成 v2。"""
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)
    store = _setup_store(tmp_path, "td_p2_04")
    ing = MarketIngestionService(store)

    # 第一批：01:00:30 内容 A -> 建立 v1
    r1 = ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_live_rec(t0, "90300", t_close + timedelta(seconds=30))],
    )
    assert r1["assigned_versions"] == ["v1"]

    # 第二批：01:00:05 内容 A -> 补入更早观察证据，v1 first_rx 更新为 01:00:05
    r2 = ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_live_rec(t0, "90300", t_close + timedelta(seconds=5))],
    )
    assert r2["assigned_versions"] == ["v1"]

    # 第三批：01:00:30 内容 B -> 同观察时间不同内容，必须明确抛出 DataConflictError
    with pytest.raises(DataConflictError, match="TD-P2-04"):
        ing.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            records=[_live_rec(t0, "90450", t_close + timedelta(seconds=30))],
        )

    # 确认未被错误建出 v2
    pit = store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_close + timedelta(minutes=1), actor_role=ActorRole.HUNTER_AGENT,
    )
    assert len(pit) == 1 and pit[0]["data_version"] == "v1" and pit[0]["close"] == "90300.00000000"


def test_td_p2_03_concurrent_partition_writes_and_incremental_index_perf(tmp_path: Path):
    """TD-P2-03：同分区并发写入协调 + 增量索引查询性能验证。"""
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    store = _setup_store(tmp_path, "conc")

    def worker(idx: int) -> list[str]:
        ing = MarketIngestionService(store)
        ev = t0 + timedelta(hours=idx)
        rec = _live_rec(ev, str(90000 + idx), ev + timedelta(hours=1, seconds=5))
        res = ing.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            records=[rec],
        )
        return res["assigned_versions"]

    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(worker, range(12)))

    assert all(r == ["v1"] for r in results)
    batches = store.index_store.list_committed_batches("binance/spot/BTCUSDT/ohlcv/1h")
    assert len(batches) == 12

    # 增量写入第 13 根耗时应远低于 0.5 秒（O(batch) 索引，不扫描全量 Parquet）
    t_start = time.perf_counter()
    worker(12)
    elapsed = time.perf_counter() - t_start
    assert elapsed < 0.5


def test_r3_p1_01_live_clock_guard_and_historical_conservative_cutoff():
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)

    ad = BinancePublicAdapter(
        transport=httpx.MockTransport(lambda req: httpx.Response(200, json=[_kline(t0, "90000")])),
        clock_fn=lambda: t_close + timedelta(seconds=2),
        max_clock_skew_seconds=5.0,
        close_safety_window_seconds=2.0,
    )
    # 正式 live 入口禁止关闭时钟保护
    with pytest.raises(SecurityViolationError, match="R3-P1-01"):
        ad.fetch_ohlcv(
            symbol="BTCUSDT", market_type="spot", timeframe="1h",
            observation_mode="live", verify_clock_skew=False,
        )

    # 历史回补临近收盘边界 (01:00:02 < 保守截止 01:00:05) -> 保持 is_final=False
    rows_near = ad.fetch_ohlcv(
        symbol="BTCUSDT", market_type="spot", timeframe="1h",
        observation_mode="historical_backfill",
    )
    assert rows_near[0]["is_final"] is False

    # 超过保守安全截止 (01:00:06) -> 可确认完成，且严格标为 UNVERIFIED_FINAL_ONLY
    ad_safe = BinancePublicAdapter(
        transport=httpx.MockTransport(lambda req: httpx.Response(200, json=[_kline(t0, "90000")])),
        clock_fn=lambda: t_close + timedelta(seconds=6),
        max_clock_skew_seconds=5.0,
        close_safety_window_seconds=2.0,
    )
    rows_safe = ad_safe.fetch_ohlcv(
        symbol="BTCUSDT", market_type="spot", timeframe="1h",
        observation_mode="historical_backfill",
    )
    assert rows_safe[0]["is_final"] is True
    assert rows_safe[0]["availability_basis"] == "UNVERIFIED_FINAL_ONLY"


def test_shared_weight_rate_limiter_across_adapters():
    now_t = [datetime(2026, 12, 1, 1, 0, 0, tzinfo=timezone.utc)]
    limiter = SharedWeightRateLimiter(
        max_weight_per_minute=4,
        window_seconds=60.0,
        max_block_seconds=5.0,
        clock_fn=lambda: now_t[0],
    )
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    transport = httpx.MockTransport(
        lambda req: httpx.Response(
            200,
            headers={"X-MBX-USED-WEIGHT-1M": "2"},
            json={"symbol": "BTCUSDT", "bidPrice": "90000", "askPrice": "90001"},
        )
    )
    ad1 = BinancePublicAdapter(transport=transport, rate_limiter=limiter, clock_fn=lambda: now_t[0])
    ad2 = BinancePublicAdapter(transport=transport, rate_limiter=limiter, clock_fn=lambda: now_t[0])

    ad1.fetch_spread(symbol="BTCUSDT", market_type="spot")
    ad2.fetch_spread(symbol="BTCUSDT", market_type="spot")
    assert limiter.last_reported_used_weight == 2

    # 第 3 次请求超出共享权重 4 且需等待 60s > max_block_seconds=5s -> 非阻塞抛出 ExchangeRateLimitError
    with pytest.raises(ExchangeRateLimitError, match="共享请求权重"):
        ad1.fetch_spread(symbol="BTCUSDT", market_type="spot")


def test_historical_backfill_pagination_resume_checkpoint_and_gaps(tmp_path: Path):
    """验证时间区间分页、限流中断续传、检查点未提交幂等重试、缺失检测与禁止静默填补。"""
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_end = t0 + timedelta(hours=5)  # 00:00..04:00 共 5 根，刻意缺 02:00 这一根以测试缺失检测
    all_klines = [
        _kline(t0, "90000"),
        _kline(t0 + timedelta(hours=1), "90100"),
        # 故意缺 t0 + 2h
        _kline(t0 + timedelta(hours=3), "90300"),
        _kline(t0 + timedelta(hours=4), "90400"),
    ]

    call_count = [0]
    inject_429_on_second = [True]

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/api/v3/klines":
            call_count[0] += 1
            if inject_429_on_second[0] and call_count[0] == 2:
                return httpx.Response(429, headers={"Retry-After": "120"})
            s_ms = int(req.url.params["startTime"])
            e_ms = int(req.url.params["endTime"])
            lim = int(req.url.params["limit"])
            matched = [k for k in all_klines if s_ms <= int(k[0]) <= e_ms][:lim]
            return httpx.Response(200, json=matched)
        return httpx.Response(404)

    now_ref = [t0 + timedelta(days=2)]
    ad = BinancePublicAdapter(
        transport=httpx.MockTransport(handler),
        max_retry_wait_seconds=30.0,
        clock_fn=lambda: now_ref[0],
    )
    store = _setup_store(tmp_path, "backfill")
    ing = MarketIngestionService(store)
    ckpt = BackfillCheckpointStore(tmp_path / "bf.db")
    dl = HistoricalBackfillDownloader(adapter=ad, ingestion=ing, checkpoint_store=ckpt, page_limit=2)

    # 1. 第 2 页触发超长 429 -> PAUSED_RATE_LIMIT
    with pytest.raises(ExchangeRateLimitError):
        dl.run_backfill(
            market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            start_time=t0, end_time=t_end,
        )
    jobs = ckpt._connect().execute("SELECT job_id, status, cursor_time FROM backfill_jobs").fetchall()
    assert len(jobs) == 1 and jobs[0][1] == "PAUSED_RATE_LIMIT"
    job_id = jobs[0][0]

    # 2. 冷却时间到期并从断点续传，且模拟检查点回退（写入已成功但游标未提交时重放）
    ad.cooldown_until = None
    now_ref[0] = now_ref[0] + timedelta(minutes=3)
    inject_429_on_second[0] = False
    ckpt.update_checkpoint(job_id, cursor_time=t0, status="PAUSED_RATE_LIMIT", pages_fetched=0, rows_written=0)
    res = dl.resume_job(job_id)
    assert res["status"] == "COMPLETED"

    # 3. 验证共落盘 4 根（零重复），且 02:00 缺口未被静默填补
    gaps = dl.detect_gaps(
        market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        start_time=t0, end_time=t_end,
    )
    assert len(gaps) == 1
    assert gaps[0]["gap_start"] == t0 + timedelta(hours=2)
    assert gaps[0]["gap_end"] == t0 + timedelta(hours=3)

    # 4. 定向补齐缺口（交易所仍无该根时保留 UNAVAILABLE_ON_EXCHANGE，绝不静默填补）
    bf_res = dl.backfill_gaps(
        market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        start_time=t0, end_time=t_end,
    )
    assert bf_res["initial_gaps"] == 1
    assert len(bf_res["remaining_gaps"]) == 1

    # 5. 验证归档完整性
    integrity = dl.verify_archive_integrity(
        market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h"
    )
    assert integrity["integrity_ok"] is True
    assert integrity["total_indexed_rows"] == 4
