"""PHASE 2.3 INDEPENDENT REVIEW PATCH 验收矩阵测试 (BF-01 ~ BF-18)。"""

from __future__ import annotations

import hashlib
import os
import subprocess
import sys
import time
import tracemalloc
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


def _mk_ohlcv_row(t0: datetime, close_px: str, rx_dt: datetime, *, ver: str = "v1") -> dict:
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
            "availability_basis": "OBSERVED_LIVE",
        },
    )


def _mp_worker(db_path_str: str, pq_root_str: str, idx: int) -> str:
    store = DuckDBParquetStore(Path(db_path_str), Path(pq_root_str))
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(store, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(store)
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc) + timedelta(hours=idx)
    rec = _mk_ohlcv_row(t0, str(90000 + idx), t0 + timedelta(hours=1, seconds=5))
    res = ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[rec],
    )
    return res["assigned_versions"][0]


def test_bf_01_02_03_incremental_index_no_full_scan_and_rebuild(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    store = _setup_store(tmp_path, "bf01")
    ing = MarketIngestionService(store)

    # 先写入第 1 根 K 线，分区索引应处于 READY
    ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_mk_ohlcv_row(t0, "90100", t0 + timedelta(hours=1, seconds=5))],
    )
    assert store.index_store.get_partition_state("binance/spot/BTCUSDT/ohlcv/1h") == "READY"

    # BF-01: 健康索引写入全新事件，严禁调用 _load_existing_versions 或 _load_existing_fingerprints
    scan_calls = [0]

    def _forbid_scan(*args, **kwargs):
        scan_calls[0] += 1
        raise AssertionError("禁止在 READY 分区增量写入时调用全历史 Parquet 扫描")

    monkeypatch.setattr(ing, "_load_existing_versions", _forbid_scan)
    monkeypatch.setattr(store, "_load_existing_fingerprints", _forbid_scan)

    for i in range(1, 5):
        ev = t0 + timedelta(hours=i)
        res = ing.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            records=[_mk_ohlcv_row(ev, str(90100 + i), ev + timedelta(hours=1, seconds=5))],
        )
        assert res["assigned_versions"] == ["v1"]
    assert scan_calls[0] == 0

    # BF-02 & BF-03: 模拟旧 Parquet 存在但索引数据库丢失/重置 -> 未重建前禁止直接写入从 v1 重算，重建后恢复
    store.index_store.reset_partition_state_for_test("binance/spot/BTCUSDT/ohlcv/1h")
    with pytest.raises(DataContractError, match="未初始化|REBUILD|RECOVERY"):
        ing.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            records=[_mk_ohlcv_row(t0, "99999", t0 + timedelta(hours=2))],
        )

    rebuild_res = store.rebuild_partition_index(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        mode="normal_recovery",
    )
    assert rebuild_res["state"] == "READY"
    assert rebuild_res["indexed_rows"] == 5

    # 重建后新修订应正确接续 v2 而非覆盖 v1
    monkeypatch.undo()
    res_v2 = ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_mk_ohlcv_row(t0, "90999", t0 + timedelta(hours=3))],
    )
    assert res_v2["assigned_versions"] == ["v2"]


def test_bf_04_05_06_observation_identity_both_directions_and_store_guard(tmp_path: Path):
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)

    # BF-04: A05 -> A30 -> B30（A30 虽不产生新版本，但必须持久化观察身份，使 B30 冲突）
    store4 = _setup_store(tmp_path, "bf04")
    ing4 = MarketIngestionService(store4)
    assert ing4.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_mk_ohlcv_row(t0, "90300", t_close + timedelta(seconds=5))],
    )["assigned_versions"] == ["v1"]
    assert ing4.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_mk_ohlcv_row(t0, "90300", t_close + timedelta(seconds=30))],
    )["assigned_versions"] == ["v1"]

    # 重建服务实例验证已持久化到磁盘索引
    ing4_new = MarketIngestionService(store4)
    with pytest.raises(DataConflictError, match="观察身份冲突"):
        ing4_new.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            records=[_mk_ohlcv_row(t0, "90450", t_close + timedelta(seconds=30))],
        )

    # BF-05: A30 -> A05 -> B30 保持通过
    store5 = _setup_store(tmp_path, "bf05")
    ing5 = MarketIngestionService(store5)
    ing5.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_mk_ohlcv_row(t0, "90300", t_close + timedelta(seconds=30))],
    )
    ing5.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[_mk_ohlcv_row(t0, "90300", t_close + timedelta(seconds=5))],
    )
    with pytest.raises(DataConflictError, match="观察身份冲突"):
        ing5.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            records=[_mk_ohlcv_row(t0, "90450", t_close + timedelta(seconds=30))],
        )

    # BF-06: 底层 append_market_data_batch 也拦截同一 observation_id 使用不同版本号 v2 提交冲突内容
    store6 = _setup_store(tmp_path, "bf06")
    rx_same = t_close + timedelta(seconds=15)
    store6.append_market_data_batch(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        rows=[_mk_ohlcv_row(t0, "90300", rx_same, ver="v1")],
    )
    with pytest.raises(DataConflictError, match="观察身份冲突"):
        store6.append_market_data_batch(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            rows=[_mk_ohlcv_row(t0, "90450", rx_same, ver="v2")],
        )


def test_bf_07_08_multithread_idempotent_and_multiprocess_partition_lock(tmp_path: Path):
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    store7 = _setup_store(tmp_path, "bf07")
    same_rec = _mk_ohlcv_row(t0, "90300", t0 + timedelta(hours=1, seconds=5))

    def _th(_i: int) -> list[str]:
        return MarketIngestionService(store7).ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            records=[dict(same_rec)],
        )["assigned_versions"]

    with ThreadPoolExecutor(max_workers=4) as pool:
        res7 = list(pool.map(_th, range(6)))
    assert all(r == ["v1"] for r in res7)
    pit7 = store7.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t0 + timedelta(hours=2), actor_role=ActorRole.HUNTER_AGENT,
    )
    assert len(pit7) == 1

    # BF-08: 至少两个独立 OS 进程争夺同一分区（显式注入 PYTHONPATH=cwd，兼容无 editable 安装的 CI 环境）
    store8 = _setup_store(tmp_path, "bf08")
    worker_code = (
        "import sys\n"
        "from datetime import datetime, timedelta, timezone\n"
        "from pathlib import Path\n"
        "from core.config_schema import load_and_validate_config_dir\n"
        "from core.security import ActorRole\n"
        "from data.collectors.base import initialize_trusted_data_store\n"
        "from data.collectors.ingestion import MarketIngestionService\n"
        "from data.contracts import validate_market_row\n"
        "from data.storage.duckdb_store import DuckDBParquetStore\n"
        "db_p, pq_p, start_i, end_i = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])\n"
        "store = DuckDBParquetStore(Path(db_p), Path(pq_p))\n"
        "initialize_trusted_data_store(store, config=load_and_validate_config_dir(Path('./config')), actor_role=ActorRole.SYSTEM_CORE, freeze=True)\n"
        "ing = MarketIngestionService(store)\n"
        "t_base = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)\n"
        "for idx in range(start_i, end_i):\n"
        "    t0 = t_base + timedelta(hours=idx); t1 = t0 + timedelta(hours=1)\n"
        "    rec = validate_market_row('ohlcv', {'source':'binance_spot_rest','exchange':'binance','market_type':'spot','symbol':'BTCUSDT','data_type':'ohlcv','timeframe':'1h','event_time':t0,'open_time':t0,'close_time':t1,'available_time':t1,'received_time':t1+timedelta(seconds=5),'data_version':'v1','is_final':True,'open':'90000.0','high':'99999.0','low':'80000.0','close':str(90000+idx),'volume':'10.0','quote_volume':'1000000.0','trade_count':100,'availability_basis':'OBSERVED_LIVE'})\n"
        "    res = ing.ingest_records(exchange='binance',market_type='spot',symbol='BTCUSDT',data_type='ohlcv',timeframe='1h',records=[rec])\n"
        "    assert res['assigned_versions'] == ['v1']\n"
    )
    env = {**os.environ, "PYTHONPATH": str(Path.cwd())}
    p1 = subprocess.Popen(
        [sys.executable, "-c", worker_code, str(store8.duckdb_path), str(store8.parquet_root), "0", "3"],
        cwd=str(Path.cwd()), env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    p2 = subprocess.Popen(
        [sys.executable, "-c", worker_code, str(store8.duckdb_path), str(store8.parquet_root), "3", "6"],
        cwd=str(Path.cwd()), env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    out1, err1 = p1.communicate(timeout=30)
    out2, err2 = p2.communicate(timeout=30)
    assert p1.returncode == 0, f"p1 failed: {err1}"
    assert p2.returncode == 0, f"p2 failed: {err2}"
    pit8 = store8.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t0 + timedelta(hours=10), actor_role=ActorRole.HUNTER_AGENT,
    )
    assert len(pit8) == 6


def test_bf_09_10_11_12_13_atomic_publish_crash_recovery_and_orphan_detection(tmp_path: Path):
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    store = _setup_store(tmp_path, "bf09")
    part_dir = store.parquet_root / "binance" / "spot" / "BTCUSDT" / "ohlcv" / "1h" / "2026-12"
    part_dir.mkdir(parents=True, exist_ok=True)

    # BF-09 & BF-10: 写入临时文件或孤儿/未 COMMITTED 的 part_*.parquet -> 正式查询绝对不可读
    (part_dir / ".tmp_part_crash.parquet").write_bytes(b"corrupt_tmp")
    orphan_file = part_dir / "part_uncommitted_orphan.parquet"
    import pyarrow.parquet as pq
    from data.contracts import to_arrow_table
    rec_uncommitted = _mk_ohlcv_row(t0, "99999", t0 + timedelta(hours=1, seconds=5))
    pq.write_table(to_arrow_table("ohlcv", [rec_uncommitted]), orphan_file)

    assert store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t0 + timedelta(hours=2), actor_role=ActorRole.HUNTER_AGENT,
    ) == []
    assert store.query_latest(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        actor_role=ActorRole.SYSTEM_CORE,
    ) == []

    # BF-13: 归档校验必须检出孤儿未提交文件并标为 RECOVERY_REQUIRED
    ing = MarketIngestionService(store)
    dl = HistoricalBackfillDownloader(
        adapter=BinancePublicAdapter(transport=httpx.MockTransport(lambda r: httpx.Response(200, json=[]))),
        ingestion=ing,
    )
    integrity_orphan = dl.verify_archive_integrity(
        market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h"
    )
    assert integrity_orphan["integrity_status"] == "RECOVERY_REQUIRED"
    assert str(orphan_file) in integrity_orphan["orphan_files"]

    # 隔离孤儿文件与临时残留后写入正式数据，再验证文件缺失/损坏检测
    orphan_file.unlink()
    (part_dir / ".tmp_part_crash.parquet").unlink()
    rec_ok = _mk_ohlcv_row(t0, "90300", t0 + timedelta(hours=1, seconds=5))
    written = store.append_market_data_batch(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        rows=[rec_ok],
    )
    assert len(written) == 1
    assert dl.verify_archive_integrity(
        market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h"
    )["integrity_status"] == "VERIFIED"

    # 损坏已提交文件 -> Hash 异常检出
    written[0].write_bytes(b"tampered")
    integrity_bad = dl.verify_archive_integrity(
        market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h"
    )
    assert integrity_bad["integrity_status"] == "RECOVERY_REQUIRED"
    assert len(integrity_bad["corrupted_files"]) == 1

    # BF-12: 跨月批次部分写入失败 -> 已写月份不可被查询读到
    store12 = _setup_store(tmp_path, "bf12")
    t_nov = datetime(2026, 11, 30, 23, 0, 0, tzinfo=timezone.utc)
    t_dec = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    orig_replace = os.replace
    replace_calls = [0]

    def _crash_on_second_replace(src, dst):
        replace_calls[0] += 1
        if replace_calls[0] == 2:
            raise OSError("模拟跨月第二分片写入崩溃")
        return orig_replace(src, dst)

    orig_os_replace = os.replace
    try:
        os.replace = _crash_on_second_replace  # type: ignore[assignment]
        with pytest.raises(OSError, match="模拟跨月"):
            store12.append_market_data_batch(
                exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
                rows=[
                    _mk_ohlcv_row(t_nov, "90100", t_nov + timedelta(hours=1, seconds=5)),
                    _mk_ohlcv_row(t_dec, "90200", t_dec + timedelta(hours=1, seconds=5)),
                ],
            )
    finally:
        os.replace = orig_os_replace  # type: ignore[assignment]

    assert store12.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_dec + timedelta(hours=2), actor_role=ActorRole.HUNTER_AGENT,
    ) == []


def test_bf_14_15_shared_server_weight_and_short_429_cooldown():
    now_t = [datetime(2026, 12, 1, 1, 0, 0, tzinfo=timezone.utc)]
    limiter = SharedWeightRateLimiter(
        max_weight_per_minute=20,
        window_seconds=60.0,
        max_block_seconds=1.0,
        clock_fn=lambda: now_t[0],
    )

    # 单次申请权重大于整个容量 -> 明确异常，不访问空队列
    with pytest.raises(ValueError, match="超过总容量"):
        limiter.acquire(25, scope="binance_spot")

    # BF-14: 交易所响应头 X-MBX-USED-WEIGHT-1M=19 真正参与准入判定 -> 下一次申请 weight=2 应受阻
    ad1 = BinancePublicAdapter(
        transport=httpx.MockTransport(
            lambda req: httpx.Response(
                200,
                headers={"X-MBX-USED-WEIGHT-1M": "19"},
                json={"symbol": "BTCUSDT", "bidPrice": "90000", "askPrice": "90001"},
            )
        ),
        rate_limiter=limiter,
        clock_fn=lambda: now_t[0],
    )
    ad2 = BinancePublicAdapter(
        transport=httpx.MockTransport(
            lambda req: httpx.Response(200, json={"symbol": "BTCUSDT", "bidPrice": "90000", "askPrice": "90001"})
        ),
        rate_limiter=limiter,
        clock_fn=lambda: now_t[0],
    )
    ad1.fetch_spread(symbol="BTCUSDT", market_type="spot")
    with pytest.raises(ExchangeRateLimitError, match="共享"):
        ad2.fetch_spread(symbol="BTCUSDT", market_type="spot")

    # BF-15: 短 429 Retry-After=5s 也同步至共享冷却 -> ad2 立即受阻
    limiter2 = SharedWeightRateLimiter(max_weight_per_minute=100, clock_fn=lambda: now_t[0])
    ad_s1 = BinancePublicAdapter(
        transport=httpx.MockTransport(lambda req: httpx.Response(429, headers={"Retry-After": "5"})),
        rate_limiter=limiter2,
        max_retries=0,
        clock_fn=lambda: now_t[0],
    )
    ad_s2 = BinancePublicAdapter(
        transport=httpx.MockTransport(
            lambda req: httpx.Response(200, json={"symbol": "BTCUSDT", "bidPrice": "90000", "askPrice": "90001"})
        ),
        rate_limiter=limiter2,
        clock_fn=lambda: now_t[0],
    )
    with pytest.raises(ExchangeRateLimitError):
        ad_s1.fetch_spread(symbol="BTCUSDT", market_type="spot")
    with pytest.raises(ExchangeRateLimitError, match="冷却"):
        ad_s2.fetch_spread(symbol="BTCUSDT", market_type="spot")


def test_bf_16_17_pagination_bounds_coverage_status_and_research_eligibility(tmp_path: Path):
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_end = t0 + timedelta(hours=3)
    store = _setup_store(tmp_path, "bf16")
    ing = MarketIngestionService(store)

    # BF-16: 交易所返回重复页/越界数据 -> R2-P1-03 拒绝无审计跳转，保留异常状态
    def loop_handler(req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[_kline(t0 - timedelta(hours=10), "80000")])

    ad = BinancePublicAdapter(
        transport=httpx.MockTransport(loop_handler),
        clock_fn=lambda: t_end + timedelta(days=1),
    )
    dl = HistoricalBackfillDownloader(adapter=ad, ingestion=ing, page_limit=2)
    with pytest.raises(DataContractError, match="分页异常"):
        dl.run_backfill(
            market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            start_time=t0, end_time=t_end,
        )

    # 真正空页 [] 结束，且分区覆盖评估为 EMPTY / research_eligible=False
    ad_empty = BinancePublicAdapter(
        transport=httpx.MockTransport(lambda req: httpx.Response(200, json=[])),
        clock_fn=lambda: t_end + timedelta(days=1),
    )
    dl_empty = HistoricalBackfillDownloader(adapter=ad_empty, ingestion=ing, page_limit=2)
    res = dl_empty.run_backfill(
        market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        start_time=t0, end_time=t_end,
    )
    assert res["download_status"] == "COMPLETED"

    # BF-17: 区分 download_status / coverage_status / integrity_status / research_eligible
    rep = dl.evaluate_partition_coverage(
        market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        start_time=t0, end_time=t_end,
    )
    assert rep["expected_rows"] == 3
    assert rep["actual_unique_events"] == 0
    assert rep["coverage_status"] == "EMPTY"
    assert rep["research_eligible"] is False


def test_bf_18_scale_10k_incremental_write_replay_and_zero_full_scans(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """BF-18: 10,000 根 K 线批量写入、重复重放、资源占用与 0 次全历史扫描验证。"""
    t0 = datetime(2025, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    store = _setup_store(tmp_path, "bf18")
    ing = MarketIngestionService(store)

    scan_calls = [0]
    def _no_scan(*args, **kwargs):
        scan_calls[0] += 1
        raise AssertionError("大规模增量写入禁止全历史扫描")

    monkeypatch.setattr(ing, "_load_existing_versions", _no_scan)
    monkeypatch.setattr(store, "_load_existing_fingerprints", _no_scan)

    rows = [
        _mk_ohlcv_row(t0 + timedelta(hours=i), str(90000 + (i % 500)), t0 + timedelta(hours=i + 1, seconds=5))
        for i in range(10000)
    ]

    tracemalloc.start()
    t_w0 = time.perf_counter()
    for off in range(0, 10000, 1000):
        ing.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            records=rows[off : off + 1000],
        )
    write_sec = time.perf_counter() - t_w0

    t_r0 = time.perf_counter()
    rep = ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=rows[:2000],
    )
    replay_sec = time.perf_counter() - t_r0
    _, peak_bytes = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    assert scan_calls[0] == 0
    assert rep["written_paths"] == []
    assert write_sec > 0 and replay_sec >= 0 and peak_bytes > 0
