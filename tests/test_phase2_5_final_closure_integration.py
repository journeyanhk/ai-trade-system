"""PHASE 2.5 FINAL CLOSURE 补充集成测试（两页崩溃 UNKNOWN 持久化、服务器滞后校时、High/Low 修订与共享限频自动绑定）。"""

from __future__ import annotations

import subprocess
import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import httpx

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole
from data.collectors.base import initialize_trusted_data_store
from data.collectors.binance import BinancePublicAdapter
from data.collectors.ingestion import MarketIngestionService
from data.derivatives import DerivativesBackfillService
from data.historical.downloader import BackfillCheckpointStore
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode


def _setup(tmp_path: Path, name: str) -> tuple[DuckDBParquetStore, MarketIngestionService]:
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return st, MarketIngestionService(st)


def test_final_int_01_server_time_lagging_blocks_premature_final() -> None:
    """FINAL-P0-01: 本地时间已过收盘但交易所服务器尚未收盘时必须标为 is_final=False。"""
    t_open = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t_close = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    ms = lambda d: int(d.timestamp() * 1000)

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/fapi/v1/time":
            # Server is 3s behind local clock (local +2s -> server -1s, NOT closed!)
            return httpx.Response(200, json={"serverTime": ms(t_close - timedelta(seconds=1))})
        if req.url.path in {"/fapi/v1/markPriceKlines", "/fapi/v1/indexPriceKlines"}:
            return httpx.Response(200, json=[[ms(t_open), "90000", "90500", "89800", "90200", "0", ms(t_close) - 1]])
        return httpx.Response(404)

    ad = BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: t_close + timedelta(seconds=2))
    assert ad.fetch_mark_price_klines(symbol="BTCUSDT", timeframe="1h")[0]["is_final"] is False
    assert ad.fetch_index_price_klines(symbol="BTCUSDT", timeframe="1h")[0]["is_final"] is False


def test_final_int_02_two_page_crash_persists_unknown_across_reopen(tmp_path: Path) -> None:
    """FINAL-P0-04-C/D: 第一页成功提交检查点、第二页提交后 os._exit(9)，重开恢复重复命中后 SQLite 持久化 UNKNOWN。"""
    db_path = tmp_path / "p2.duckdb"
    pq_root = tmp_path / "pq_p2"
    cp_path = tmp_path / "cp_p2.sqlite"
    job_id_file = tmp_path / "job_id_p2.txt"

    crash_code = f"""
import os
from pathlib import Path
from datetime import datetime, timedelta, timezone
import httpx
from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole
from data.collectors.base import initialize_trusted_data_store
from data.collectors.binance import BinancePublicAdapter
from data.collectors.ingestion import MarketIngestionService
from data.derivatives import DerivativesBackfillService
from data.historical.downloader import BackfillCheckpointStore
from data.storage.duckdb_store import DuckDBParquetStore

t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
t1 = t0 + timedelta(hours=8)
t2 = t1 + timedelta(hours=8)
ms = lambda d: int(d.timestamp() * 1000)

st = DuckDBParquetStore(Path({str(db_path)!r}), Path({str(pq_root)!r}))
cfg = load_and_validate_config_dir(Path("./config"))
initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
ing = MarketIngestionService(st)
cp = BackfillCheckpointStore(Path({str(cp_path)!r}))

orig_update = cp.update_checkpoint
calls = {{"n": 0}}
def crash_on_second_page(job_id, **kwargs):
    calls["n"] += 1
    if calls["n"] == 1:
        Path({str(job_id_file)!r}).write_text(job_id, encoding="utf-8")
        return orig_update(job_id, **kwargs)
    os._exit(9)
cp.update_checkpoint = crash_on_second_page

pages = {{"n": 0}}
def handler(req):
    pages["n"] += 1
    if pages["n"] == 1:
        return httpx.Response(200, json=[{{"symbol": "BTCUSDT", "fundingRate": "0.0001", "fundingTime": ms(t0)}}])
    return httpx.Response(200, json=[{{"symbol": "BTCUSDT", "fundingRate": "0.0002", "fundingTime": ms(t1)}}])

ad = BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: t2 + timedelta(hours=1))
svc = DerivativesBackfillService(adapter=ad, ingestion=ing, checkpoint_store=cp)
svc.run_funding_backfill(symbol="BTCUSDT", start_time=t0, end_time=t2, page_limit=1)
"""
    p1 = subprocess.run([sys.executable, "-c", crash_code], capture_output=True, text=True, check=False)
    assert p1.returncode == 9, p1.stderr
    job_id = job_id_file.read_text(encoding="utf-8").strip()

    # Confirm page 1 committed non-zero count before crash
    cp_mid = BackfillCheckpointStore(cp_path)
    mid = cp_mid.get_job(job_id)
    assert mid is not None and mid["job_committed_rows"] == 1

    recover_code = f"""
from pathlib import Path
from datetime import datetime, timedelta, timezone
import httpx
from data.collectors.binance import BinancePublicAdapter
from data.collectors.ingestion import MarketIngestionService
from data.derivatives import DerivativesBackfillService
from data.historical.downloader import BackfillCheckpointStore
from data.storage.duckdb_store import DuckDBParquetStore

t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
t1 = t0 + timedelta(hours=8)
t2 = t1 + timedelta(hours=8)
ms = lambda d: int(d.timestamp() * 1000)

st = DuckDBParquetStore(Path({str(db_path)!r}), Path({str(pq_root)!r}))
ing = MarketIngestionService(st)
cp = BackfillCheckpointStore(Path({str(cp_path)!r}))
def handler(req):
    start_ms = int(req.url.params.get("startTime", "0"))
    if start_ms <= ms(t1):
        return httpx.Response(200, json=[{{"symbol": "BTCUSDT", "fundingRate": "0.0002", "fundingTime": ms(t1)}}])
    return httpx.Response(200, json=[])
ad = BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: t2 + timedelta(hours=1))
svc = DerivativesBackfillService(adapter=ad, ingestion=ing, checkpoint_store=cp)
res = svc.resume_job({job_id!r})
assert res["status"] == "COMPLETED"
assert res["job_committed_rows"] == "UNKNOWN"
"""
    p2 = subprocess.run([sys.executable, "-c", recover_code], capture_output=True, text=True, check=False)
    assert p2.returncode == 0, p2.stderr

    # Reopening checkpoint SQLite MUST still return UNKNOWN (NULL in DB, NOT page 1's 1!)
    cp_after = BackfillCheckpointStore(cp_path)
    assert cp_after.get_job(job_id)["job_committed_rows"] == "UNKNOWN"


def test_final_int_03_mark_bar_high_low_revision_same_close(tmp_path: Path) -> None:
    """GROUP D: Mark 参考 K 线 Close 不变但 High/Low 变化通过正式 Ingestion 产生合法 v2 修订。"""
    st, ing = _setup(tmp_path, "hl_rev")
    t_open = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t_close = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    base = {
        "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "mark_price", "timeframe": "1h", "event_time": t_open, "open_time": t_open, "close_time": t_close,
        "available_time": t_close, "availability_basis": "OBSERVED_LIVE", "data_version": "v1", "is_final": True,
        "open": Decimal("90000"), "high": Decimal("90500"), "low": Decimal("89800"),
        "close": Decimal("90200"), "mark_price": Decimal("90200"),
    }
    r1 = ing.ingest_records(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="mark_price", timeframe="1h",
                            records=[{**base, "received_time": t_close + timedelta(seconds=5)}])
    r2 = ing.ingest_records(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="mark_price", timeframe="1h",
                            records=[{**base, "high": Decimal("90600"), "received_time": t_close + timedelta(seconds=20)}])
    assert r1["assigned_versions"] == ["v1"] and r2["assigned_versions"] == ["v2"]

    st2 = DuckDBParquetStore(tmp_path / "hl_rev.duckdb", tmp_path / "pq_hl_rev")
    initialize_trusted_data_store(st2, config=load_and_validate_config_dir(Path("./config")), actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    q1 = st2.query_point_in_time(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="mark_price", timeframe="1h",
                                 decision_time=t_close + timedelta(seconds=10), actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.OBSERVED_AS_OF)
    q2 = st2.query_point_in_time(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="mark_price", timeframe="1h",
                                 decision_time=t_close + timedelta(seconds=25), actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.OBSERVED_AS_OF)
    assert Decimal(q1[0]["high"]) == Decimal("90500")
    assert Decimal(q2[0]["high"]) == Decimal("90600")


def test_final_int_04_backfill_service_auto_binds_shared_limiter(tmp_path: Path) -> None:
    """FINAL-P1-01-A: 未显式传入 rate_limiter 的适配器接入 DerivativesBackfillService 后自动绑定共享限频器。"""
    st, ing = _setup(tmp_path, "auto_lim")
    cp = BackfillCheckpointStore(tmp_path / "cp_lim.sqlite")
    ad = BinancePublicAdapter(transport=httpx.MockTransport(lambda req: httpx.Response(200, json=[])))
    assert ad._rate_limiter is None
    DerivativesBackfillService(adapter=ad, ingestion=ing, checkpoint_store=cp)
    assert ad._rate_limiter is not None
