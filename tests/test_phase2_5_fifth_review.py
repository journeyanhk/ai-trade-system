"""PHASE 2.5 第五轮独立源码审查（R5）补充端到端验收测试。"""

from __future__ import annotations

import subprocess
import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import httpx
import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole
from data.collectors.base import initialize_trusted_data_store
from data.collectors.binance import BinancePublicAdapter
from data.collectors.ingestion import MarketIngestionService
from data.collectors.rate_limiter import SharedRateLimitExceededError, SharedWeightRateLimiter
from data.derivatives import (
    DerivativesBackfillService,
    FundingScheduleRecord,
    FundingScheduleResolver,
)
from data.historical.downloader import BackfillCheckpointStore
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode
from data.storage.index_store import compute_market_event_key


def _setup(tmp_path: Path, name: str) -> tuple[DuckDBParquetStore, MarketIngestionService]:
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return st, MarketIngestionService(st)


def test_r5_e2e_01_unknown_persists_across_multiple_resumes(tmp_path: Path) -> None:
    """FINAL-P0-04: 两页 os._exit(9) 崩溃 -> 恢复1(max_pages=1) -> 重开 -> 恢复2(合法空页) -> 仍为 UNKNOWN。"""
    db_path = tmp_path / "r5_unk.duckdb"
    pq_root = tmp_path / "pq_r5_unk"
    cp_path = tmp_path / "cp_r5_unk.sqlite"
    job_id_file = tmp_path / "job_id.txt"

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
initialize_trusted_data_store(st, config=load_and_validate_config_dir(Path("./config")), actor_role=ActorRole.SYSTEM_CORE, freeze=True)
ing = MarketIngestionService(st)
cp = BackfillCheckpointStore(Path({str(cp_path)!r}))

orig_update = cp.update_checkpoint
calls = {{"n": 0}}
def crash_p2(job_id, **kwargs):
    calls["n"] += 1
    if calls["n"] == 1:
        Path({str(job_id_file)!r}).write_text(job_id, encoding="utf-8")
        return orig_update(job_id, **kwargs)
    os._exit(9)
cp.update_checkpoint = crash_p2

pages = {{"n": 0}}
def handler(req):
    pages["n"] += 1
    if pages["n"] == 1:
        return httpx.Response(200, json=[{{"symbol": "BTCUSDT", "fundingRate": "0.0001", "fundingTime": ms(t0)}}])
    return httpx.Response(200, json=[{{"symbol": "BTCUSDT", "fundingRate": "0.0002", "fundingTime": ms(t1)}}])

ad = BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: t2 + timedelta(hours=1))
DerivativesBackfillService(adapter=ad, ingestion=ing, checkpoint_store=cp).run_funding_backfill(
    symbol="BTCUSDT", start_time=t0, end_time=t2, page_limit=1
)
"""
    p1 = subprocess.run([sys.executable, "-c", crash_code], capture_output=True, text=True, check=False)
    assert p1.returncode == 9, p1.stderr
    job_id = job_id_file.read_text(encoding="utf-8").strip()

    # First resume (max_pages=1 -> PAUSED_MAX_PAGES, hits duplicate on t1 -> UNKNOWN)
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=8)
    t2 = t1 + timedelta(hours=8)
    ms = lambda d: int(d.timestamp() * 1000)

    st1 = DuckDBParquetStore(db_path, pq_root)
    cp1 = BackfillCheckpointStore(cp_path)
    ad1 = BinancePublicAdapter(
        transport=httpx.MockTransport(lambda req: httpx.Response(200, json=[{"symbol": "BTCUSDT", "fundingRate": "0.0002", "fundingTime": ms(t1)}])),
        clock_fn=lambda: t2 + timedelta(hours=1),
    )
    r1 = DerivativesBackfillService(adapter=ad1, ingestion=MarketIngestionService(st1), checkpoint_store=cp1).resume_job(job_id, max_pages=1)
    assert r1["job_committed_rows"] == "UNKNOWN"

    # Reopen Store & Checkpoint, second resume hits valid empty page -> COMPLETED, STILL UNKNOWN!
    st2 = DuckDBParquetStore(db_path, pq_root)
    cp2 = BackfillCheckpointStore(cp_path)
    ad2 = BinancePublicAdapter(
        transport=httpx.MockTransport(lambda req: httpx.Response(200, json=[])),
        clock_fn=lambda: t2 + timedelta(hours=1),
    )
    r2 = DerivativesBackfillService(adapter=ad2, ingestion=MarketIngestionService(st2), checkpoint_store=cp2).resume_job(job_id, max_pages=5)
    assert r2["status"] == "COMPLETED"
    assert r2["job_committed_rows"] == "UNKNOWN"


def test_r5_e2e_02_partial_pending_final_resume_completes_all_3_bars(tmp_path: Path) -> None:
    """FINAL-P0-04: PARTIAL_PENDING_FINAL 同一 job_id 推进时钟后恢复完成全部 3 根且无重复版本。"""
    t0 = datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc)
    t1, t2, t3 = t0 + timedelta(hours=1), t0 + timedelta(hours=2), t0 + timedelta(hours=3)
    ms = lambda d: int(d.timestamp() * 1000)
    now = [t2 + timedelta(minutes=30)]

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/fapi/v1/time":
            return httpx.Response(200, json={"serverTime": ms(now[0])})
        if req.url.path == "/fapi/v1/markPriceKlines":
            start_ms = int(req.url.params.get("startTime", "0"))
            all_bars = [
                [ms(t0), "90000", "90100", "89900", "90050", "0", ms(t1) - 1],
                [ms(t1), "90050", "90150", "89950", "90100", "0", ms(t2) - 1],
                [ms(t2), "90100", "90200", "90000", "90150", "0", ms(t3) - 1],
            ]
            return httpx.Response(200, json=[b for b in all_bars if b[0] >= start_ms])
        return httpx.Response(404)

    st, ing = _setup(tmp_path, "r5_ppf")
    cp = BackfillCheckpointStore(tmp_path / "cp_ppf.sqlite")
    ad = BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: now[0])
    svc = DerivativesBackfillService(adapter=ad, ingestion=ing, checkpoint_store=cp)

    j1 = svc.run_mark_kline_backfill(symbol="BTCUSDT", timeframe="1h", start_time=t0, end_time=t3, page_limit=10)
    assert j1["status"] == "PARTIAL_PENDING_FINAL" and j1["rows_written"] == 2

    # Advance clock past t3 + safety window and resume SAME job_id
    now[0] = t3 + timedelta(seconds=10)
    j2 = svc.resume_job(j1["job_id"])
    assert j2["status"] == "COMPLETED" and j2["rows_written"] == 3


def test_r5_e2e_03_run_oi_backfill_persists_and_excludes_unverified_pit(tmp_path: Path) -> None:
    """FINAL-P1-02: 真实 Mock HTTP 执行 run_oi_backfill() -> SQLite/Parquet -> 重开 -> 严格 PIT 排除 UNVERIFIED。"""
    t0 = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    ms = lambda d: int(d.timestamp() * 1000)

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/futures/data/openInterestHist":
            return httpx.Response(
                200,
                json=[{"symbol": "BTCUSDT", "sumOpenInterest": "1234.5", "sumOpenInterestValue": "111105000.0", "timestamp": ms(t0)}],
            )
        return httpx.Response(404)

    st, ing = _setup(tmp_path, "r5_oi")
    cp = BackfillCheckpointStore(tmp_path / "cp_oi.sqlite")
    ad = BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: t1 + timedelta(hours=1))
    svc = DerivativesBackfillService(adapter=ad, ingestion=ing, checkpoint_store=cp)
    job = svc.run_oi_backfill(symbol="BTCUSDT", period="1h", start_time=t0, end_time=t1, page_limit=10)
    assert job["status"] == "COMPLETED" and job["rows_written"] == 1

    # Reopen store and confirm strict PIT excludes UNVERIFIED_FINAL_ONLY
    st2 = DuckDBParquetStore(tmp_path / "r5_oi.duckdb", tmp_path / "pq_r5_oi")
    initialize_trusted_data_store(st2, config=load_and_validate_config_dir(Path("./config")), actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    pit = st2.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="open_interest", timeframe="1h",
        decision_time=t1 + timedelta(hours=2), actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.MARKET_AS_OF,
    )
    assert pit == []


def test_r5_e2e_04_proof_upgrade_preserves_event_proof_links_after_reopen(tmp_path: Path) -> None:
    """FINAL-P0-02-D: 相同经济事件从证明 A 升级至证明 B，重开 Store 后仍可审计两条证明关联。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    st, ing = _setup(tmp_path, "r5_pl")
    rec_a = FundingScheduleRecord("binance", "BTCUSDT", 8, t0 - timedelta(days=10), None, "binance_fapi_fundingInfo", t0, "sv_a")
    rec_b = FundingScheduleRecord("binance", "BTCUSDT", 8, t0 - timedelta(days=10), None, "binance_fapi_fundingInfo", t0 + timedelta(seconds=10), "sv_b")
    res_a, res_b = FundingScheduleResolver([rec_a]), FundingScheduleResolver([rec_b])
    res_a.persist_to_index_store(st.index_store)
    res_b.persist_to_index_store(st.index_store)
    ev_a = res_a.resolve_as_of(exchange="binance", symbol="BTCUSDT", settlement_time=t0, decision_time=t0)
    ev_b = res_b.resolve_as_of(exchange="binance", symbol="BTCUSDT", settlement_time=t0, decision_time=t0 + timedelta(seconds=10))

    base = {
        "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "funding_rate", "timeframe": "8h", "event_time": t0,
        "availability_basis": "OBSERVED_LIVE", "data_version": "v1", "is_final": True,
        "funding_rate": Decimal("0.0001"), "rate_kind": "SETTLED",
        "funding_interval_hours": 8, "funding_interval_status": "CONFIRMED",
        "interval_evidence_type": "EXCHANGE_OFFICIAL_SCHEDULE",
        "interval_source": "binance_fapi_fundingInfo",
    }
    ing.ingest_records(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h", records=[{
        **base, "available_time": t0, "received_time": t0 + timedelta(seconds=5),
        "interval_evidence_id": ev_a.interval_evidence_id, "interval_verified_at": t0, "schedule_version_id": "sv_a",
    }])
    ing.ingest_records(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h", records=[{
        **base, "available_time": t0 + timedelta(seconds=10), "received_time": t0 + timedelta(seconds=15),
        "interval_evidence_id": ev_b.interval_evidence_id, "interval_verified_at": t0 + timedelta(seconds=10), "schedule_version_id": "sv_b",
    }])

    st2 = DuckDBParquetStore(tmp_path / "r5_pl.duckdb", tmp_path / "pq_r5_pl")
    mk = compute_market_event_key(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h", event_time=t0, subtype="SETTLED")
    links = st2.index_store.list_funding_event_proofs(mk)
    link_ids = {l["interval_evidence_id"] for l in links}
    assert ev_a.interval_evidence_id in link_ids and ev_b.interval_evidence_id in link_ids


def test_r5_e2e_05_multidimensional_weight_and_request_count_budget() -> None:
    """FINAL-P1-01: 请求必须同时满足 weight 与 max_requests_per_minute 双重预算。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    lim = SharedWeightRateLimiter(
        max_weight_per_minute=600,
        max_requests_per_minute=2,
        max_block_seconds=0.0,
        clock_fn=lambda: t0,
    )
    assert lim.acquire(1, scope="perp:fapi") > 0
    assert lim.acquire(1, scope="perp:fapi") > 0
    # Weight is only 2/600, but request count is 2/2 -> MUST block!
    with pytest.raises(SharedRateLimitExceededError):
        lim.acquire(1, scope="perp:fapi")
