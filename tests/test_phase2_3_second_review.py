"""PHASE 2.3 SECOND INDEPENDENT REVIEW 强制回归矩阵 (R2-BF-01 ~ R2-BF-15)。"""

from __future__ import annotations

import os
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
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


def _kline(t0: datetime, close_px: str) -> list:
    t1 = t0 + timedelta(hours=1)
    return [_ms(t0), "90000.0", "99999.0", "80000.0", close_px, "10.0", _ms(t1) - 1, "1000000.0", 100, "0", "0", "0"]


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


def test_r2_bf_01_02_03_04_recovery_authority_missing_file_and_journal_rebuild(tmp_path: Path):
    # R2-BF-01: 跨月第二分片写入失败后，执行受控索引恢复，第一分片绝不可成为正式可见记录
    store1 = _setup_store(tmp_path, "r2_bf01")
    t_nov = datetime(2026, 11, 30, 23, 0, 0, tzinfo=timezone.utc)
    t_dec = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    orig_replace = os.replace
    calls = [0]

    def _crash_second(src, dst):
        calls[0] += 1
        if calls[0] == 2:
            raise OSError("模拟跨月第二分片写入失败")
        return orig_replace(src, dst)

    try:
        os.replace = _crash_second  # type: ignore[assignment]
        with pytest.raises(OSError, match="模拟跨月"):
            store1.append_market_data_batch(
                exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
                rows=[
                    _mk_ohlcv(t_nov, "90100", t_nov + timedelta(hours=1, seconds=5)),
                    _mk_ohlcv(t_dec, "90200", t_dec + timedelta(hours=1, seconds=5)),
                ],
            )
    finally:
        os.replace = orig_replace  # type: ignore[assignment]

    rec_res = store1.rebuild_partition_index(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        mode="normal_recovery",
    )
    assert rec_res["state"] == "READY"
    assert store1.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_dec + timedelta(hours=2), actor_role=ActorRole.HUNTER_AGENT,
    ) == []

    # R2-BF-02: 已提交跨月批次丢失一个文件 -> 正式查询严禁静默返回半批数据
    store2 = _setup_store(tmp_path, "r2_bf02")
    written2 = store2.append_market_data_batch(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        rows=[
            _mk_ohlcv(t_nov, "90100", t_nov + timedelta(hours=1, seconds=5)),
            _mk_ohlcv(t_dec, "90200", t_dec + timedelta(hours=1, seconds=5)),
        ],
    )
    assert len(written2) == 2
    written2[0].unlink()
    with pytest.raises(DataContractError, match="缺失|RECOVERY_REQUIRED"):
        store2.query_point_in_time(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            decision_time=t_dec + timedelta(hours=2), actor_role=ActorRole.HUNTER_AGENT,
        )

    # R2-BF-03 & R2-BF-04: A05 -> A30 -> 元数据重置后从不可变日志恢复 -> B30 仍冲突；无日志时必须 RECOVERY_REQUIRED
    store3 = _setup_store(tmp_path, "r2_bf03")
    ing3 = MarketIngestionService(store3)
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_c = t0 + timedelta(hours=1)
    ing3.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_mk_ohlcv(t0, "90300", t_c + timedelta(seconds=5))],
    )
    ing3.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_mk_ohlcv(t0, "90300", t_c + timedelta(seconds=30))],
    )
    store3.index_store.reset_partition_state_for_test("binance/spot/BTCUSDT/ohlcv/1h")
    rec3 = store3.rebuild_partition_index(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        mode="normal_recovery",
    )
    assert rec3["state"] == "READY"
    with pytest.raises(DataConflictError, match="观察身份冲突"):
        ing3.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            records=[_mk_ohlcv(t0, "90450", t_c + timedelta(seconds=30))],
        )

    # 删除不可变日志且重置索引 -> normal_recovery 无可信依据，必须 RECOVERY_REQUIRED
    journal_path = store3.parquet_root / "_metadata" / "commit_journal.jsonl"
    assert journal_path.exists()
    journal_path.unlink()
    store3.index_store.reset_partition_state_for_test("binance/spot/BTCUSDT/ohlcv/1h")
    with pytest.raises(DataContractError, match="RECOVERY_REQUIRED"):
        store3.rebuild_partition_index(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            mode="normal_recovery",
        )
    assert store3.index_store.get_partition_state("binance/spot/BTCUSDT/ohlcv/1h") == "RECOVERY_REQUIRED"


def test_r2_bf_05_06_07_atomic_obs_evidence_late_b20_and_batch_orders(tmp_path: Path):
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_c = t0 + timedelta(hours=1)

    # R2-BF-05: 同批次 [A05, A30] 在正式 Parquet 发布前注入异常 -> 不得留下指向不存在修订的观察证据
    store5 = _setup_store(tmp_path, "r2_bf05")
    ing5 = MarketIngestionService(store5)
    orig_replace = os.replace

    def _boom(src, dst):
        raise OSError("模拟发布前崩溃")

    try:
        os.replace = _boom  # type: ignore[assignment]
        with pytest.raises(OSError, match="模拟发布前崩溃"):
            ing5.ingest_records(
                exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
                records=[
                    _mk_ohlcv(t0, "90300", t_c + timedelta(seconds=5)),
                    _mk_ohlcv(t0, "90300", t_c + timedelta(seconds=30)),
                ],
            )
    finally:
        os.replace = orig_replace  # type: ignore[assignment]

    # 崩溃后重新写入不同内容也不得被幽灵观察阻塞，且确认未残留任何观察记录
    res_clean = ing5.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_mk_ohlcv(t0, "90450", t_c + timedelta(seconds=30))],
    )
    assert res_clean["assigned_versions"] == ["v1"]

    # R2-BF-06: A05 -> A30 -> B20 迟到异值，不得使 01:00:35 错误返回 B
    store6 = _setup_store(tmp_path, "r2_bf06")
    ing6 = MarketIngestionService(store6)
    ing6.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_mk_ohlcv(t0, "90300", t_c + timedelta(seconds=5))],
    )
    ing6.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_mk_ohlcv(t0, "90300", t_c + timedelta(seconds=30))],
    )
    with pytest.raises(DataConflictError):
        ing6.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            records=[_mk_ohlcv(t0, "90450", t_c + timedelta(seconds=20))],
        )
    pit35 = store6.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_c + timedelta(seconds=35), actor_role=ActorRole.HUNTER_AGENT,
    )
    assert len(pit35) == 1 and pit35[0]["close"] == "90300.00000000" and pit35[0]["data_version"] == "v1"

    # R2-BF-07: [A05, A30] -> B30 与 [A30, A05] -> B30 均必须拒绝 B30
    for idx, pair in enumerate(
        [
            [_mk_ohlcv(t0, "90300", t_c + timedelta(seconds=5)), _mk_ohlcv(t0, "90300", t_c + timedelta(seconds=30))],
            [_mk_ohlcv(t0, "90300", t_c + timedelta(seconds=30)), _mk_ohlcv(t0, "90300", t_c + timedelta(seconds=5))],
        ]
    ):
        st = _setup_store(tmp_path, f"r2_bf07_{idx}")
        ig = MarketIngestionService(st)
        assert ig.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            records=pair,
        )["assigned_versions"] == ["v1", "v1"]
        with pytest.raises(DataConflictError, match="观察身份冲突"):
            ig.ingest_records(
                exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
                records=[_mk_ohlcv(t0, "90450", t_c + timedelta(seconds=30))],
            )


def test_r2_bf_08_09_server_weight_590_of_600_concurrency_and_shared_cooldown():
    now_t = [datetime(2026, 12, 1, 1, 0, 10, tzinfo=timezone.utc)]
    limiter = SharedWeightRateLimiter(
        max_weight_per_minute=600,
        window_seconds=60.0,
        max_block_seconds=1.0,
        clock_fn=lambda: now_t[0],
    )
    # 服务端最近一次报告 X-MBX-USED-WEIGHT-1M = 590
    ad = BinancePublicAdapter(
        transport=httpx.MockTransport(
            lambda req: httpx.Response(
                200,
                headers={"X-MBX-USED-WEIGHT-1M": "590"},
                json={"symbol": "BTCUSDT", "bidPrice": "90000", "askPrice": "90001"},
            )
        ),
        rate_limiter=limiter,
        clock_fn=lambda: now_t[0],
    )
    ad.fetch_spread(symbol="BTCUSDT", market_type="spot")

    # R2-BF-08: 无新响应头之前，连续申请 6 次 weight=2 -> 前 5 次允许（合计 10），第 6 次必须拒绝
    ad_no_hdr = BinancePublicAdapter(
        transport=httpx.MockTransport(
            lambda req: httpx.Response(200, json={"symbol": "BTCUSDT", "bidPrice": "90000", "askPrice": "90001"})
        ),
        rate_limiter=limiter,
        clock_fn=lambda: now_t[0],
    )
    for _ in range(5):
        ad_no_hdr.fetch_spread(symbol="BTCUSDT", market_type="spot")
    with pytest.raises(ExchangeRateLimitError, match="共享请求权重"):
        ad_no_hdr.fetch_spread(symbol="BTCUSDT", market_type="spot")

    # R2-BF-09: 多线程预算竞争不超额
    limiter_mt = SharedWeightRateLimiter(
        max_weight_per_minute=10,
        window_seconds=60.0,
        max_block_seconds=0.1,
        clock_fn=lambda: now_t[0],
    )
    ok_cnt = [0]
    fail_cnt = [0]

    def _hit(_i: int) -> None:
        try:
            limiter_mt.acquire(2, scope="binance_spot")
            ok_cnt[0] += 1
        except Exception:
            fail_cnt[0] += 1

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(_hit, range(10)))
    assert ok_cnt[0] == 5 and fail_cnt[0] == 5


def test_r2_bf_10_11_12_cross_process_job_lock_crash_before_ckpt_and_exact_rows(tmp_path: Path):
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_end = t0 + timedelta(hours=3)
    store = _setup_store(tmp_path, "r2_bf11")
    ing = MarketIngestionService(store)

    # 预先写入第 1 根，测试 R2-BF-12 混合重复 + 新增页面时 rows_written 严格等于实际新增数 (2)
    ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_mk_ohlcv(t0, "90000", t0 + timedelta(hours=1, seconds=5), basis="UNVERIFIED_FINAL_ONLY")],
    )

    klines = [_kline(t0, "90000"), _kline(t0 + timedelta(hours=1), "90100"), _kline(t0 + timedelta(hours=2), "90200")]
    ad = BinancePublicAdapter(
        transport=httpx.MockTransport(lambda req: httpx.Response(200, json=klines)),
        clock_fn=lambda: t_end + timedelta(days=2),
    )
    ckpt = BackfillCheckpointStore(tmp_path / "bf11.db")
    dl = HistoricalBackfillDownloader(adapter=ad, ingestion=ing, checkpoint_store=ckpt, page_limit=5)
    # HistoricalBackfillDownloader 必须自动绑定受控共享限频器
    assert dl.adapter._rate_limiter is not None

    res12 = dl.run_backfill(
        market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        start_time=t0, end_time=t_end,
    )
    assert res12["rows_written"] == 2  # 3 条中 1 条重复，仅计实际新增 2 条

    # R2-BF-11: 真实子进程在正式批次 COMMITTED 之后、检查点更新之前异常终止 (os._exit(1))，全新进程恢复
    store_cr = _setup_store(tmp_path, "r2_bf11_crash")
    ckpt_cr_path = tmp_path / "bf11_crash.db"
    ckpt_cr = BackfillCheckpointStore(ckpt_cr_path)
    job_id = ckpt_cr.create_job(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        start_time=t0, end_time=t_end,
    )

    crash_script = (
        "import os, sys, httpx\n"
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
        "store = DuckDBParquetStore(Path(db_p), Path(pq_p))\n"
        "initialize_trusted_data_store(store, config=load_and_validate_config_dir(Path('./config')), actor_role=ActorRole.SYSTEM_CORE, freeze=True)\n"
        "ing = MarketIngestionService(store)\n"
        "ckpt = BackfillCheckpointStore(Path(ck_p))\n"
        "t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)\n"
        "def ms(d): return int(d.timestamp()*1000)\n"
        "kl = [[ms(t0+timedelta(hours=i)),'90000.0','99999.0','80000.0',str(90000+i),'10.0',ms(t0+timedelta(hours=i+1))-1,'1000000.0',100,'0','0','0'] for i in range(3)]\n"
        "ad = BinancePublicAdapter(transport=httpx.MockTransport(lambda r: httpx.Response(200, json=kl)), clock_fn=lambda: t0+timedelta(days=2))\n"
        "orig_upd = ckpt.update_checkpoint\n"
        "cnt = [0]\n"
        "def crash_after_commit(*a, **kw):\n"
        "    cnt[0] += 1\n"
        "    if cnt[0] == 2: os._exit(9)\n"
        "    return orig_upd(*a, **kw)\n"
        "ckpt.update_checkpoint = crash_after_commit\n"
        "HistoricalBackfillDownloader(adapter=ad, ingestion=ing, checkpoint_store=ckpt, page_limit=5).resume_job(jid)\n"
    )
    env = {**os.environ, "PYTHONPATH": str(Path.cwd())}
    p_crash = subprocess.run(
        [sys.executable, "-c", crash_script, str(store_cr.duckdb_path), str(store_cr.parquet_root), str(ckpt_cr_path), job_id],
        cwd=str(Path.cwd()), env=env, capture_output=True, text=True,
    )
    assert p_crash.returncode == 9

    # 全新进程恢复（且验证 Completed 任务不被覆盖）
    recover_script = (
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
        "store = DuckDBParquetStore(Path(db_p), Path(pq_p))\n"
        "initialize_trusted_data_store(store, config=load_and_validate_config_dir(Path('./config')), actor_role=ActorRole.SYSTEM_CORE, freeze=True)\n"
        "ing = MarketIngestionService(store)\n"
        "ckpt = BackfillCheckpointStore(Path(ck_p))\n"
        "t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)\n"
        "def ms(d): return int(d.timestamp()*1000)\n"
        "kl = [[ms(t0+timedelta(hours=i)),'90000.0','99999.0','80000.0',str(90000+i),'10.0',ms(t0+timedelta(hours=i+1))-1,'1000000.0',100,'0','0','0'] for i in range(3)]\n"
        "ad = BinancePublicAdapter(transport=httpx.MockTransport(lambda r: httpx.Response(200, json=kl)), clock_fn=lambda: t0+timedelta(days=2))\n"
        "res = HistoricalBackfillDownloader(adapter=ad, ingestion=ing, checkpoint_store=ckpt, page_limit=5).resume_job(jid)\n"
        "assert res['status'] == 'COMPLETED'\n"
    )
    p_rec = subprocess.run(
        [sys.executable, "-c", recover_script, str(store_cr.duckdb_path), str(store_cr.parquet_root), str(ckpt_cr_path), job_id],
        cwd=str(Path.cwd()), env=env, capture_output=True, text=True,
    )
    assert p_rec.returncode == 0, p_rec.stderr
    cov_cr = HistoricalBackfillDownloader(adapter=ad, ingestion=MarketIngestionService(store_cr), checkpoint_store=ckpt_cr).evaluate_partition_coverage(
        market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h", start_time=t0, end_time=t_end
    )
    assert cov_cr["actual_unique_events"] == 3 and cov_cr["archive_complete"] is True

    # R2-BF-10: 两个 CheckpointStore 实例并发锁验证
    ckpt_a = BackfillCheckpointStore(ckpt_cr_path)
    ckpt_b = BackfillCheckpointStore(ckpt_cr_path)
    assert ckpt_a.get_job(job_id)["status"] == "COMPLETED"
    # 已完成任务不能被旧游标覆盖
    ckpt_b.update_checkpoint(job_id, cursor_time=t0, status="RUNNING", pages_fetched=0, rows_written=0)
    assert ckpt_a.get_job(job_id)["status"] == "COMPLETED"


def test_r2_bf_13_14_15_pit_eligibility_row_mismatch_and_pagination_guards(tmp_path: Path):
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_end = t0 + timedelta(hours=2)
    store = _setup_store(tmp_path, "r2_bf13")
    ing = MarketIngestionService(store)

    # R2-BF-13: UNVERIFIED_FINAL_ONLY 覆盖完整区间 -> archive_complete=True 但 verified_pit_eligible=False
    ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[
            _mk_ohlcv(t0, "90100", t0 + timedelta(hours=2), basis="UNVERIFIED_FINAL_ONLY"),
            _mk_ohlcv(t0 + timedelta(hours=1), "90200", t0 + timedelta(hours=2), basis="UNVERIFIED_FINAL_ONLY"),
        ],
    )
    dl = HistoricalBackfillDownloader(
        adapter=BinancePublicAdapter(transport=httpx.MockTransport(lambda r: httpx.Response(200, json=[]))),
        ingestion=ing,
    )
    cov = dl.evaluate_partition_coverage(
        market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h", start_time=t0, end_time=t_end
    )
    assert cov["archive_complete"] is True
    assert cov["exploratory_research_eligible"] is True
    assert cov["verified_pit_eligible"] is False
    assert cov["conflicting_events"] == "NOT_CHECKED"

    # R2-BF-14: manifest row_count 与实际物理行数不一致 -> RECOVERY_REQUIRED
    with sqlite3.connect(str(store.index_store.index_db_path)) as con:
        con.execute("UPDATE batch_manifest SET row_count = 999")
        con.commit()
    integ = dl.verify_archive_integrity(market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h")
    assert integ["integrity_status"] == "RECOVERY_REQUIRED"

    # R2-BF-15: 未对齐周期边界拒绝；全部越界页不得无审计跳过；Funding 批量拒绝
    with pytest.raises(DataContractError, match="对齐"):
        dl.run_backfill(
            market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            start_time=t0 + timedelta(minutes=15), end_time=t_end,
        )
    with pytest.raises(DataContractError, match="funding_rate|限制为"):
        dl.run_backfill(
            market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h",
            start_time=t0, end_time=t0 + timedelta(hours=16),
        )

    # 全部返回越界老 K 线 -> 不得直接将 cursor 跳到 end_time 并标为 COMPLETED
    ad_oob = BinancePublicAdapter(
        transport=httpx.MockTransport(lambda r: httpx.Response(200, json=[_kline(t0 - timedelta(hours=5), "90000")])),
        clock_fn=lambda: t_end + timedelta(days=1),
    )
    dl_oob = HistoricalBackfillDownloader(adapter=ad_oob, ingestion=ing)
    with pytest.raises(DataContractError, match="越界|无进展"):
        dl_oob.run_backfill(
            market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            start_time=t0, end_time=t_end,
        )
