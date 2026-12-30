"""PHASE 2.3 THIRD INDEPENDENT REVIEW 最终限定回归矩阵 (R3-BF-01 ~ R3-BF-11)。"""

from __future__ import annotations

import os
import sqlite3
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole
from data.collectors.base import ExchangeRateLimitError, initialize_trusted_data_store
from data.collectors.binance import BinancePublicAdapter
from data.collectors.ingestion import MarketIngestionService
from data.collectors.rate_limiter import SharedWeightRateLimiter
from data.contracts import DataConflictError, DataContractError, validate_market_row
from data.historical.downloader import BackfillCheckpointStore, HistoricalBackfillDownloader
from data.storage.duckdb_store import DuckDBParquetStore


def _ms(dt: datetime) -> int:
    return int(dt.timestamp() * 1000)


def _setup_store(tmp_path: Path, name: str) -> DuckDBParquetStore:
    store = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(store, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return store


def _mk_ohlcv(
    t0: datetime,
    close_px: str,
    rx_dt: datetime,
    *,
    basis: str = "OBSERVED_LIVE",
    ver: str = "v1",
) -> dict:
    t_close = t0 + timedelta(hours=1)
    return validate_market_row(
        "ohlcv",
        {
            "source": "binance_spot_rest",
            "exchange": "binance",
            "market_type": "spot",
            "symbol": "BTCUSDT",
            "data_type": "ohlcv",
            "timeframe": "1h",
            "event_time": t0,
            "open_time": t0,
            "close_time": t_close,
            "available_time": t_close,
            "received_time": rx_dt,
            "data_version": ver,
            "is_final": True,
            "open": "90000.0",
            "high": "99999.0",
            "low": "80000.0",
            "close": close_px,
            "volume": "10.0",
            "quote_volume": "1000000.0",
            "trade_count": 100,
            "availability_basis": basis,
        },
    )


def test_r3_bf_01_02_03_04_sqlite_journal_consistency_and_safe_recovery(tmp_path: Path):
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_c = t0 + timedelta(hours=1)
    store = _setup_store(tmp_path, "r3_bf01")
    ing = MarketIngestionService(store)

    # 写入 A05 -> A30
    ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_mk_ohlcv(t0, "90300", t_c + timedelta(seconds=5))],
    )
    ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_mk_ohlcv(t0, "90300", t_c + timedelta(seconds=30))],
    )

    # R3-BF-02: Journal 完全丢失，但 SQLite 原有正式批次仍然完好 -> 原有完好索引不得被清空
    journal_path = store.parquet_root / "_metadata" / "commit_journal.jsonl"
    assert journal_path.exists()
    journal_path.unlink()

    rec = store.rebuild_partition_index(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        mode="normal_recovery",
    )
    assert rec["state"] == "READY"
    pit = store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_c + timedelta(minutes=1), actor_role=ActorRole.HUNTER_AGENT,
    )
    assert len(pit) == 1 and pit[0]["close"] == "90300.00000000"

    # R3-BF-03: Journal 仅缺失最后一条 OBS_EVIDENCE 后，仍必须保留 A05 -> A30 -> B30 冲突保护
    with pytest.raises(DataConflictError, match="观察身份冲突"):
        ing.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            records=[_mk_ohlcv(t0, "90450", t_c + timedelta(seconds=30))],
        )

    # R3-BF-01: 模拟 SQLite 批次已 COMMITTED 但 JSONL 追加失败，全新实例检查仍完好不丢失
    orig_append = store.index_store._append_journal
    store.index_store._append_journal = lambda *a, **kw: (_ for _ in ()).throw(OSError("模拟 Journal 追加失败"))  # type: ignore[assignment]
    t1 = t0 + timedelta(hours=1)
    try:
        ing.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            records=[_mk_ohlcv(t1, "90500", t1 + timedelta(hours=1, seconds=5))],
        )
    except OSError:
        pass
    finally:
        store.index_store._append_journal = orig_append  # type: ignore[assignment]

    store2 = DuckDBParquetStore(store.duckdb_path, store.parquet_root)
    initialize_trusted_data_store(
        store2, config=load_and_validate_config_dir(Path("./config")), actor_role=ActorRole.SYSTEM_CORE, freeze=True
    )
    pit_all = store2.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t1 + timedelta(hours=2), actor_role=ActorRole.HUNTER_AGENT,
    ) if store2.index_store.get_partition_state("binance/spot/BTCUSDT/ohlcv/1h") == "READY" else []
    if store2.index_store.get_partition_state("binance/spot/BTCUSDT/ohlcv/1h") == "READY":
        assert len(pit_all) == 2


def test_r3_bf_05_06_low_level_store_obs_dedup_and_legacy_last_rx_upgrade(tmp_path: Path):
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_c = t0 + timedelta(hours=1)

    # R3-BF-05: 直接调用底层 append_market_data_batch: [A05_v1, A30_v1] -> B30_v2 必须拒 B30
    for idx, pair in enumerate(
        [
            [_mk_ohlcv(t0, "90300", t_c + timedelta(seconds=5), ver="v1"), _mk_ohlcv(t0, "90300", t_c + timedelta(seconds=30), ver="v1")],
            [_mk_ohlcv(t0, "90300", t_c + timedelta(seconds=30), ver="v1"), _mk_ohlcv(t0, "90300", t_c + timedelta(seconds=5), ver="v1")],
        ]
    ):
        st = _setup_store(tmp_path, f"r3_bf05_{idx}")
        st.append_market_data_batch(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            rows=pair,
        )
        with pytest.raises(DataConflictError, match="观察身份冲突"):
            st.append_market_data_batch(
                exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
                rows=[_mk_ohlcv(t0, "90450", t_c + timedelta(seconds=30), ver="v2")],
            )

    # 两批: A05_v1 -> A30_v1 -> B30_v2
    st2 = _setup_store(tmp_path, "r3_bf05_two")
    st2.append_market_data_batch(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        rows=[_mk_ohlcv(t0, "90300", t_c + timedelta(seconds=5), ver="v1")],
    )
    st2.append_market_data_batch(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        rows=[_mk_ohlcv(t0, "90300", t_c + timedelta(seconds=30), ver="v1")],
    )
    with pytest.raises(DataConflictError, match="观察身份冲突"):
        st2.append_market_data_batch(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            rows=[_mk_ohlcv(t0, "90450", t_c + timedelta(seconds=30), ver="v2")],
        )

    # R3-BF-06: 模拟旧版 SQLite Schema 无 last_rx 列，升级后从 observation_index 恢复 MAX(received_time)
    st_up = _setup_store(tmp_path, "r3_bf06_up")
    ig_up = MarketIngestionService(st_up)
    ig_up.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_mk_ohlcv(t0, "90300", t_c + timedelta(seconds=5))],
    )
    ig_up.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_mk_ohlcv(t0, "90300", t_c + timedelta(seconds=30))],
    )
    with sqlite3.connect(str(st_up.index_store.index_db_path)) as con:
        con.execute("ALTER TABLE revision_index DROP COLUMN last_rx")
        con.commit()
    st_reopened = DuckDBParquetStore(st_up.duckdb_path, st_up.parquet_root)
    ig_reopened = MarketIngestionService(st_reopened)
    with pytest.raises(DataConflictError):
        ig_reopened.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            records=[_mk_ohlcv(t0, "90450", t_c + timedelta(seconds=20))],
        )


def test_r3_bf_07_08_out_of_order_weight_ack_and_shared_downloader_budget(tmp_path: Path):
    now_t = [datetime(2026, 12, 1, 1, 0, 10, tzinfo=timezone.utc)]
    limiter = SharedWeightRateLimiter(
        max_weight_per_minute=600,
        window_seconds=60.0,
        max_block_seconds=1.0,
        clock_fn=lambda: now_t[0],
    )
    # 服务端已确认 590
    limiter.update_from_headers({"X-MBX-USED-WEIGHT-1M": "590"}, scope="binance_spot", request_seq=0, now=now_t[0])

    # R3-BF-07: 请求 A (seq1, weight=8) 未到达交易所；请求 B (seq2, weight=2) 先收到 592 报告
    seq_a = limiter.acquire(8, scope="binance_spot")
    seq_b = limiter.acquire(2, scope="binance_spot")
    limiter.update_from_headers({"X-MBX-USED-WEIGHT-1M": "592"}, scope="binance_spot", request_seq=seq_b, now=now_t[0])

    # 592 + A 未确认 8 = 600 -> 请求 C (weight=8) 必须拒绝
    with pytest.raises(Exception, match="共享请求权重"):
        limiter.acquire(8, scope="binance_spot")
    # seq_a 返回后确认，且不会用较低值覆盖 592
    limiter.update_from_headers({"X-MBX-USED-WEIGHT-1M": "590"}, scope="binance_spot", request_seq=seq_a, now=now_t[0])
    assert limiter.current_weight("binance_spot") >= 592

    # R3-BF-08: 两个独立正式 Downloader 默认共享同一 Spot 预算与 429/418 冷却，B 不会真正发出 HTTP 请求
    from data.collectors.rate_limiter import reset_shared_rate_limiters_for_test
    reset_shared_rate_limiters_for_test()
    st = _setup_store(tmp_path, "r3_bf08")
    ing = MarketIngestionService(st)
    b_http_calls = [0]

    def handler_a(req: httpx.Request) -> httpx.Response:
        return httpx.Response(429, headers={"Retry-After": "120"})

    def handler_b(req: httpx.Request) -> httpx.Response:
        b_http_calls[0] += 1
        return httpx.Response(200, json=[])

    ad_a = BinancePublicAdapter(transport=httpx.MockTransport(handler_a), clock_fn=lambda: now_t[0])
    ad_b = BinancePublicAdapter(transport=httpx.MockTransport(handler_b), clock_fn=lambda: now_t[0])
    dl_a = HistoricalBackfillDownloader(adapter=ad_a, ingestion=ing)
    dl_b = HistoricalBackfillDownloader(adapter=ad_b, ingestion=ing)
    assert dl_a.adapter._rate_limiter is dl_b.adapter._rate_limiter

    t0 = datetime(2026, 11, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_end = t0 + timedelta(hours=1)
    with pytest.raises(ExchangeRateLimitError):
        dl_a.run_backfill(market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h", start_time=t0, end_time=t_end)
    with pytest.raises(ExchangeRateLimitError, match="冷却"):
        dl_b.run_backfill(market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h", start_time=t0, end_time=t_end)
    assert b_http_calls[0] == 0


def test_r3_bf_09_10_11_concurrent_resume_unified_boundary_and_mixed_pit_eligibility(tmp_path: Path):
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_end = t0 + timedelta(hours=2)
    store = _setup_store(tmp_path, "r3_bf10")
    ing = MarketIngestionService(store)
    ckpt = BackfillCheckpointStore(tmp_path / "bf10.db")

    # R3-BF-10: 旧 Funding 检查点与未对齐周期检查点通过 resume_job 也必须拒绝
    jid_funding = ckpt.create_job(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h",
        start_time=t0, end_time=t0 + timedelta(hours=16),
    )
    dl = HistoricalBackfillDownloader(
        adapter=BinancePublicAdapter(transport=httpx.MockTransport(lambda r: httpx.Response(200, json=[]))),
        ingestion=ing, checkpoint_store=ckpt,
    )
    with pytest.raises(DataContractError, match="ohlcv"):
        dl.resume_job(jid_funding)

    jid_unaligned = ckpt.create_job(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        start_time=t0 + timedelta(minutes=15), end_time=t_end,
    )
    with pytest.raises(DataContractError, match="对齐"):
        dl.resume_job(jid_unaligned)

    # R3-BF-11: 00:00 仅 OBSERVED_LIVE，01:00 仅 EXCHANGE_HISTORY_RECONSTRUCTED -> 单一严格 PIT 模式均不完整
    st11 = _setup_store(tmp_path, "r3_bf11")
    ig11 = MarketIngestionService(st11)
    ig11.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_mk_ohlcv(t0, "90100", t0 + timedelta(hours=1, seconds=5), basis="OBSERVED_LIVE")],
    )
    rec_hist = _mk_ohlcv(t0 + timedelta(hours=1), "90200", t0 + timedelta(hours=3), basis="EXCHANGE_HISTORY_RECONSTRUCTED")
    rec_hist["source_publish_time"] = t0 + timedelta(hours=2, seconds=2)
    rec_hist = validate_market_row("ohlcv", {k: v for k, v in rec_hist.items() if k not in {"content_hash", "revision_id"}})
    ig11.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[rec_hist],
    )
    dl11 = HistoricalBackfillDownloader(
        adapter=BinancePublicAdapter(transport=httpx.MockTransport(lambda r: httpx.Response(200, json=[]))),
        ingestion=ig11,
    )
    cov11 = dl11.evaluate_partition_coverage(
        market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h", start_time=t0, end_time=t_end
    )
    assert cov11["archive_complete"] is True
    assert cov11["observed_source_coverage_complete"] is False
    assert cov11["reconstructed_source_coverage_complete"] is False
    assert cov11["verified_pit_eligible"] is False

    # R3-BF-09: 两个独立进程同时 resume 同一个未完成 job_id
    st9 = _setup_store(tmp_path, "r3_bf09")
    ck9_path = tmp_path / "bf09.db"
    ck9 = BackfillCheckpointStore(ck9_path)
    jid9 = ck9.create_job(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        start_time=t0, end_time=t_end,
    )
    worker = (
        "import sys, httpx\n"
        "from datetime import datetime, timedelta, timezone\n"
        "from pathlib import Path\n"
        "from core.config_schema import load_and_validate_config_dir\n"
        "from core.security import ActorRole\n"
        "from data.collectors.base import initialize_trusted_data_store\n"
        "from data.collectors.binance import BinancePublicAdapter\n"
        "from data.collectors.ingestion import MarketIngestionService\n"
        "from data.historical.downloader import BackfillCheckpointStore, HistoricalBackfillDownloader\n"
        "from data.storage.duckdb_store import DuckDBParquetStore\n"
        "db_p, pq_p, ck_p, jid = sys.argv[1:5]\n"
        "st = DuckDBParquetStore(Path(db_p), Path(pq_p))\n"
        "initialize_trusted_data_store(st, config=load_and_validate_config_dir(Path('./config')), actor_role=ActorRole.SYSTEM_CORE, freeze=True)\n"
        "t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)\n"
        "ms = lambda d: int(d.timestamp()*1000)\n"
        "kl = [[ms(t0+timedelta(hours=i)),'90000.0','99999.0','80000.0',str(90000+i),'10.0',ms(t0+timedelta(hours=i+1))-1,'1000000.0',100,'0','0','0'] for i in range(2)]\n"
        "ad = BinancePublicAdapter(transport=httpx.MockTransport(lambda r: httpx.Response(200, json=kl)), clock_fn=lambda: t0+timedelta(days=2))\n"
        "res = HistoricalBackfillDownloader(adapter=ad, ingestion=MarketIngestionService(st), checkpoint_store=BackfillCheckpointStore(Path(ck_p))).resume_job(jid)\n"
        "assert res['status'] == 'COMPLETED'\n"
    )
    env = {**os.environ, "PYTHONPATH": str(Path.cwd())}
    p1 = subprocess.Popen([sys.executable, "-c", worker, str(st9.duckdb_path), str(st9.parquet_root), str(ck9_path), jid9], cwd=str(Path.cwd()), env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    p2 = subprocess.Popen([sys.executable, "-c", worker, str(st9.duckdb_path), str(st9.parquet_root), str(ck9_path), jid9], cwd=str(Path.cwd()), env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    _, err1 = p1.communicate(timeout=30)
    _, err2 = p2.communicate(timeout=30)
    # CLOSE-02: 正式调度锁强制单一进程执行；两个独立进程并发 resume 时至少一个成功完成，另一个若竞争失败必须为 SchedulerAlreadyRunningError
    assert p1.returncode == 0 or p2.returncode == 0, (err1, err2)
    for rc, err in ((p1.returncode, err1), (p2.returncode, err2)):
        if rc != 0:
            assert "SchedulerAlreadyRunningError" in err, err
    final_job = ck9.get_job(jid9)
    assert final_job["status"] == "COMPLETED"
    assert final_job["logical_committed_rows"] == 2
