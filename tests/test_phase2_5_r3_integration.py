"""PHASE 2.5 R3 生产链路集成与真实子进程崩溃恢复测试（Groups A-G 补强）。"""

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
from data.collectors.base import ExchangeRateLimitError, initialize_trusted_data_store
from data.collectors.binance import BinancePublicAdapter
from data.collectors.ingestion import MarketIngestionService
from data.collectors.rate_limiter import SharedWeightRateLimiter
from data.contracts import DataContractError, validate_market_row
from data.derivatives import (
    DerivativesBackfillService,
    FundingCashflowCalculator,
    FundingCostEligibility,
    FundingPositionSnapshot,
    FundingScheduleRecord,
    FundingScheduleResolver,
    FundingSettlementEvent,
    OpeningFlatProof,
)
from data.historical.downloader import BackfillCheckpointStore, SchedulerAlreadyRunningError, trusted_scheduler_lock_path
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode


def _setup(tmp_path: Path, name: str) -> tuple[DuckDBParquetStore, MarketIngestionService]:
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return st, MarketIngestionService(st)


def test_r3_int_01_funding_proof_persistence_and_instrument_isolation(tmp_path: Path) -> None:
    """R3-P0-01: BTC 与 ETH 同周期/同区间/同版本号必须生成不同证明 ID，重开 Store 可反查。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st, _ = _setup(tmp_path, "proof_reopen")
    r_btc = FundingScheduleRecord("binance", "BTCUSDT", 8, t0, None, "binance_fapi_fundingInfo", t0, "sv1")
    r_eth = FundingScheduleRecord("binance", "ETHUSDT", 8, t0, None, "binance_fapi_fundingInfo", t0, "sv1")
    res = FundingScheduleResolver([r_btc, r_eth])
    ids = res.persist_to_index_store(st.index_store)
    assert len(ids) == 2 and ids[0] != ids[1]

    # Fresh Store reopening same index DB
    st2 = DuckDBParquetStore(tmp_path / "proof_reopen.duckdb", tmp_path / "pq_proof_reopen")
    reloaded = FundingScheduleResolver.from_index_store(st2.index_store)
    ev_btc = reloaded.resolve_as_of(exchange="binance", symbol="BTCUSDT", settlement_time=t0 + timedelta(hours=8), decision_time=t0)
    ev_eth = reloaded.resolve_as_of(exchange="binance", symbol="ETHUSDT", settlement_time=t0 + timedelta(hours=8), decision_time=t0)
    assert ev_btc.interval_status == "CONFIRMED" and ev_eth.interval_status == "CONFIRMED"
    assert ev_btc.interval_evidence_id != ev_eth.interval_evidence_id


def test_r3_int_02_strict_revision_num_and_cashflow_gates() -> None:
    """R3-P0-02/03: 严格正整数修订号、OpeningFlatProof、data_quality、过期价格及非法 position_side。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    for bad in (True, False, 1.5, Decimal("2"), "v1", 0, -1):
        with pytest.raises(DataContractError):
            FundingSettlementEvent(
                exchange="binance", market_type="perp", symbol="BTCUSDT", contract_type="LINEAR_USDT_PERP",
                settlement_time=t0, information_available_time=t0 + timedelta(seconds=5),
                rate_kind="SETTLED", settled_funding_rate=Decimal("0.0001"),
                settlement_reference_price=Decimal("10000"), settlement_price_source="mark_price",
                settlement_price_time=t0, funding_event_identity="e_bad", funding_revision_id="v1",
                availability_basis="OBSERVED_LIVE", funding_revision_num=bad,  # type: ignore[arg-type]
            )
    with pytest.raises(DataContractError):
        FundingPositionSnapshot("px", t0, Decimal("1"), "YOLO", exchange="binance", market_type="perp", symbol="BTCUSDT")

    calc = FundingCashflowCalculator()
    ev = FundingSettlementEvent(
        exchange="binance", market_type="perp", symbol="BTCUSDT", contract_type="LINEAR_USDT_PERP",
        settlement_time=t0, information_available_time=t0 + timedelta(seconds=5),
        rate_kind="SETTLED", settled_funding_rate=Decimal("0.0001"),
        settlement_reference_price=Decimal("10000"), settlement_price_source="mark_price",
        settlement_price_time=t0 - timedelta(hours=2),
        funding_event_identity="e_stale", funding_revision_id="v1", availability_basis="OBSERVED_LIVE",
    )
    pos = FundingPositionSnapshot("p1", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
    assert calc.calculate_single(event=ev, position=pos, max_price_age_seconds=60.0).calculation_status == FundingCostEligibility.STALE_REFERENCE_PRICE

    bad_q = FundingSettlementEvent(
        exchange="binance", market_type="perp", symbol="BTCUSDT", contract_type="LINEAR_USDT_PERP",
        settlement_time=t0, information_available_time=t0 + timedelta(seconds=5),
        rate_kind="SETTLED", settled_funding_rate=Decimal("0.0001"),
        settlement_reference_price=Decimal("10000"), settlement_price_source="mark_price",
        settlement_price_time=t0, funding_event_identity="e_q", funding_revision_id="v1",
        availability_basis="OBSERVED_LIVE", data_quality="CORRUPT",
    )
    assert calc.calculate_single(event=bad_q, position=pos).calculation_status == FundingCostEligibility.BAD_DATA_QUALITY

    # Bare opening_position_flat=True WITHOUT proof MUST remain MISSING_POSITION_EVIDENCE
    out_no_proof = calc.calculate_series(events=[ev], position_snapshots=[], opening_position_flat=True)
    assert out_no_proof[0][0].calculation_status == FundingCostEligibility.MISSING_POSITION_EVIDENCE

    # With controlled OpeningFlatProof -> COMPUTABLE 0
    proof = OpeningFlatProof(
        "pf_01", "binance", "perp", "BTCUSDT",
        t0 - timedelta(days=1), "ledger_genesis",
        effective_to=t0 + timedelta(hours=1),
    )
    out_ok = calc.calculate_series(events=[ev], position_snapshots=[], opening_flat_proof=proof)
    assert out_ok[0][0].calculation_status == FundingCostEligibility.COMPUTABLE
    assert out_ok[0][0].funding_cashflow == Decimal("0")


def test_r3_int_03_multi_event_deterministic_recomputation_group_c() -> None:
    """GROUP C / R2-16: 多事件、正负费率、减仓、平仓、修订差额与新计算器完全一致重算。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=8)
    t2 = t1 + timedelta(hours=8)
    evs = [
        FundingSettlementEvent("binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=5), "SETTLED", Decimal("0.00012345"), Decimal("90000"), "mark_price", t0, "ev0", "ev0:v1", "OBSERVED_LIVE", 1),
        FundingSettlementEvent("binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t1, t1 + timedelta(seconds=5), "SETTLED", Decimal("-0.00005"), Decimal("91000"), "mark_price", t1, "ev1", "ev1:v1", "OBSERVED_LIVE", 1),
        FundingSettlementEvent("binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t2, t2 + timedelta(seconds=5), "SETTLED", Decimal("0.0002"), Decimal("92000"), "mark_price", t2, "ev2", "ev2:v1", "OBSERVED_LIVE", 1),
        FundingSettlementEvent("binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=30), "SETTLED", Decimal("0.0002"), Decimal("90000"), "mark_price", t0, "ev0", "ev0:v2", "OBSERVED_LIVE", 2),
    ]
    snaps = [
        FundingPositionSnapshot("s0", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT"),
        FundingPositionSnapshot("s1", t1 - timedelta(minutes=1), Decimal("0.5"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT"),
        FundingPositionSnapshot("s2", t2 - timedelta(minutes=1), Decimal("0"), "FLAT", exchange="binance", market_type="perp", symbol="BTCUSDT"),
    ]
    c1, c2 = FundingCashflowCalculator(), FundingCashflowCalculator()
    r1 = c1.calculate_series(events=evs, position_snapshots=snaps, context_id="ctx_a")
    r2 = c2.calculate_series(events=list(reversed(evs)), position_snapshots=list(reversed(snaps)), context_id="ctx_a")
    assert c1.total_applied_cashflow() == c2.total_applied_cashflow()
    # ev0 final (v2): -1 * 90000 * 0.0002 = -18; ev1: -0.5 * 91000 * (-0.00005) = +2.275; ev2: 0
    assert c1.total_applied_cashflow() == Decimal("-15.725")
    assert [x[0].funding_event_id for x in r1] == [x[0].funding_event_id for x in r2]


def test_r3_int_04_real_subprocess_crash_before_checkpoint_recovery(tmp_path: Path) -> None:
    """R3-P1-02-A: 真实子进程提交正式 Parquet/SQLite 后、更新检查点前 os._exit(9)，新进程幂等恢复。"""
    db_path = tmp_path / "crash.duckdb"
    pq_root = tmp_path / "pq_crash"
    cp_path = tmp_path / "cp_crash.sqlite"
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
ms = lambda d: int(d.timestamp() * 1000)

st = DuckDBParquetStore(Path({str(db_path)!r}), Path({str(pq_root)!r}))
cfg = load_and_validate_config_dir(Path("./config"))
initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
ing = MarketIngestionService(st)
cp = BackfillCheckpointStore(Path({str(cp_path)!r}))

orig_update = cp.update_checkpoint
def crash_before_checkpoint(job_id, **kwargs):
    Path({str(job_id_file)!r}).write_text(job_id, encoding="utf-8")
    os._exit(9)
cp.update_checkpoint = crash_before_checkpoint

def handler(req):
    return httpx.Response(200, json=[{{"symbol": "BTCUSDT", "fundingRate": "0.0001", "fundingTime": ms(t0)}}])

ad = BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: t1 + timedelta(hours=1))
svc = DerivativesBackfillService(adapter=ad, ingestion=ing, checkpoint_store=cp)
svc.run_funding_backfill(symbol="BTCUSDT", start_time=t0, end_time=t1, page_limit=10)
"""
    p1 = subprocess.run([sys.executable, "-c", crash_code], capture_output=True, text=True, check=False)
    assert p1.returncode == 9, f"Expected exit code 9, got {p1.returncode}: {p1.stderr}"
    job_id = job_id_file.read_text(encoding="utf-8").strip()

    cp = BackfillCheckpointStore(cp_path)
    pre_job = cp.get_job(job_id)
    assert pre_job is not None and pre_job["status"] == "PENDING" and pre_job["rows_written"] == 0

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
ms = lambda d: int(d.timestamp() * 1000)

st = DuckDBParquetStore(Path({str(db_path)!r}), Path({str(pq_root)!r}))
ing = MarketIngestionService(st)
cp = BackfillCheckpointStore(Path({str(cp_path)!r}))
def handler(req):
    return httpx.Response(200, json=[{{"symbol": "BTCUSDT", "fundingRate": "0.0001", "fundingTime": ms(t0)}}])
ad = BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: t1 + timedelta(hours=1))
svc = DerivativesBackfillService(adapter=ad, ingestion=ing, checkpoint_store=cp)
res = svc.resume_job({job_id!r})
assert res["status"] == "COMPLETED"
# 恢复重复命中不得将真实已提交行数静默冒充为 0
assert res["job_committed_rows"] == "UNKNOWN"
assert res["duplicate_hit_rows"] == 1
"""
    p2 = subprocess.run([sys.executable, "-c", recover_code], capture_output=True, text=True, check=False)
    assert p2.returncode == 0, p2.stderr


def test_r3_int_05_cross_process_scheduler_lock_and_no_http(tmp_path: Path) -> None:
    """R3-P1-02-B: 独立子进程持正式调度锁期间，第二任务拒绝且发出 0 次 HTTP 请求。"""
    st, ing = _setup(tmp_path, "lock_comp")
    cp = BackfillCheckpointStore(tmp_path / "cp_lock.sqlite")
    lock_path = trusted_scheduler_lock_path(st)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    holder_code = f"""
import fcntl, sys
fh = open({str(lock_path)!r}, "a+")
fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
print("LOCKED", flush=True)
sys.stdin.readline()
"""
    proc = subprocess.Popen(
        [sys.executable, "-c", holder_code],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
    )
    try:
        assert proc.stdout is not None and proc.stdout.readline().strip() == "LOCKED"
        calls = {"n": 0}
        def handler(req: httpx.Request) -> httpx.Response:
            calls["n"] += 1
            return httpx.Response(200, json=[])
        ad = BinancePublicAdapter(transport=httpx.MockTransport(handler))
        svc = DerivativesBackfillService(adapter=ad, ingestion=ing, checkpoint_store=cp)
        t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
        with pytest.raises(SchedulerAlreadyRunningError):
            svc.run_funding_backfill(symbol="BTCUSDT", start_time=t0, end_time=t0 + timedelta(hours=8))
        assert calls["n"] == 0
    finally:
        if proc.stdin is not None:
            proc.stdin.write("release\n")
            proc.stdin.flush()
        proc.wait(timeout=5)


def test_r3_int_06_trade_mark_index_isolated_same_slot(tmp_path: Path) -> None:
    """R3-P0-04-D: 同标的同时间槽的 OHLCV / Mark / Index 独立归档查询，互不覆盖。"""
    st, ing = _setup(tmp_path, "tmi_iso")
    t_open = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t_close = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    common = {
        "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "timeframe": "1h", "event_time": t_open, "open_time": t_open, "close_time": t_close,
        "available_time": t_close, "received_time": t_close + timedelta(seconds=2),
        "availability_basis": "OBSERVED_LIVE", "data_version": "v1", "is_final": True,
        "open": Decimal("90000"), "high": Decimal("90500"), "low": Decimal("89800"), "close": Decimal("90200"),
    }
    ing.ingest_records(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
                       records=[{**common, "data_type": "ohlcv", "volume": Decimal("100")}])
    ing.ingest_records(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="mark_price", timeframe="1h",
                       records=[{**common, "data_type": "mark_price", "mark_price": Decimal("90200")}])
    ing.ingest_records(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="index_price", timeframe="1h",
                       records=[{**common, "data_type": "index_price", "index_price": Decimal("90200")}])
    for dt in ("ohlcv", "mark_price", "index_price"):
        rows = st.query_point_in_time(
            exchange="binance", market_type="perp", symbol="BTCUSDT", data_type=dt, timeframe="1h",
            decision_time=t_close + timedelta(seconds=10), actor_role=ActorRole.STRATEGIST_AGENT,
            query_mode=PITQueryMode.OBSERVED_AS_OF,
        )
        assert len(rows) == 1 and rows[0]["data_type"] == dt


def test_r3_int_07_http_429_long_retry_after_shared_cooldown() -> None:
    """R3-P1-01-E: 长 Retry-After HTTP 429 触发非阻塞冷却并阻断同一 scope 后续请求。"""
    t0 = [datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)]
    lim = SharedWeightRateLimiter(clock_fn=lambda: t0[0])
    calls = {"n": 0}

    def handler(req: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        return httpx.Response(429, headers={"Retry-After": "90"}, json={"code": -1003, "msg": "Too many requests"})

    ad = BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: t0[0], rate_limiter=lim, max_retry_wait_seconds=10.0)
    with pytest.raises(ExchangeRateLimitError):
        ad.fetch_funding_rate_history(symbol="BTCUSDT")
    assert calls["n"] == 1
    with pytest.raises(ExchangeRateLimitError):
        ad.fetch_funding_rate_history(symbol="BTCUSDT")
    assert calls["n"] == 1
