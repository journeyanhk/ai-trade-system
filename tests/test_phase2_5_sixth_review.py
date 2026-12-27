"""PHASE 2.5 第六轮定向验收证据补强测试（OI 原始归档重开校验、未来 08:00 目标三重事前观察、跨日月逐字段重算）。"""

from __future__ import annotations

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
from data.collectors.rate_limiter import get_shared_rate_limiter, reset_shared_rate_limiters_for_test
from data.derivatives import (
    DerivativesBackfillService,
    FundingCashflowCalculator,
    FundingPositionSnapshot,
    FundingSettlementEvent,
)
from data.historical.downloader import BackfillCheckpointStore
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode


def _setup(tmp_path: Path, name: str) -> tuple[DuckDBParquetStore, MarketIngestionService]:
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return st, MarketIngestionService(st)


def test_r6_ev_01_oi_raw_archive_values_verified_after_reopen(tmp_path: Path) -> None:
    """FINAL-P1-02: 重新打开 Store 直接校验原始 OI 归档的数量、价值、单位及来源。"""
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

    st, ing = _setup(tmp_path, "r6_oi_raw")
    cp = BackfillCheckpointStore(tmp_path / "cp_oi_raw.sqlite")
    ad = BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: t1 + timedelta(hours=1))
    svc = DerivativesBackfillService(adapter=ad, ingestion=ing, checkpoint_store=cp)
    job = svc.run_oi_backfill(symbol="BTCUSDT", period="1h", start_time=t0, end_time=t1, page_limit=10)
    assert job["status"] == "COMPLETED" and job["rows_written"] == 1

    st2 = DuckDBParquetStore(tmp_path / "r6_oi_raw.duckdb", tmp_path / "pq_r6_oi_raw")
    initialize_trusted_data_store(st2, config=load_and_validate_config_dir(Path("./config")), actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    # query_latest excludes UNVERIFIED_FINAL_ONLY by design; verify committed raw Parquet archive directly
    import pyarrow.parquet as pq
    files = st2.index_store.list_committed_files("binance/perp/BTCUSDT/open_interest/1h")
    assert len(files) == 1
    raw_rows = pq.read_table(files[0]).to_pylist()
    assert len(raw_rows) == 1
    assert Decimal(str(raw_rows[0]["open_interest"])) == Decimal("1234.5")
    assert Decimal(str(raw_rows[0]["open_interest_value"])) == Decimal("111105000.0")
    assert raw_rows[0]["open_interest_unit"] == "BASE"
    assert raw_rows[0]["source"] == "binance_perp_data_rest"
    assert raw_rows[0]["availability_basis"] == "UNVERIFIED_FINAL_ONLY"


def test_r6_ev_02_future_0800_funding_three_indicative_and_settled_pit(tmp_path: Path) -> None:
    """GROUP A: 同未来 08:00 目标 07:30 A / 07:45 B / 07:55 C 事前观察与 08:00:05 结算独立可见性。"""
    st, ing = _setup(tmp_path, "r6_grp_a")
    t_target = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    obs = [
        (datetime(2026, 12, 1, 7, 30, tzinfo=timezone.utc), "0.0001"),
        (datetime(2026, 12, 1, 7, 45, tzinfo=timezone.utc), "0.0002"),
        (datetime(2026, 12, 1, 7, 55, tzinfo=timezone.utc), "0.0003"),
    ]
    for ot, rate in obs:
        ing.ingest_records(
            exchange="binance", market_type="perp", symbol="BTCUSDT",
            data_type="funding_rate", timeframe="unknown",
            records=[{
                "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
                "data_type": "funding_rate", "timeframe": "unknown", "event_time": t_target,
                "available_time": ot, "received_time": ot + timedelta(seconds=2),
                "availability_basis": "OBSERVED_LIVE", "data_version": "v1", "is_final": True,
                "funding_rate": Decimal(rate), "rate_kind": "INDICATIVE", "funding_interval_status": "UNKNOWN",
            }],
        )
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="funding_rate", timeframe="unknown",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "funding_rate", "timeframe": "unknown", "event_time": t_target,
            "available_time": t_target, "received_time": t_target + timedelta(seconds=5),
            "availability_basis": "OBSERVED_LIVE", "data_version": "v1", "is_final": True,
            "funding_rate": Decimal("0.0004"), "rate_kind": "SETTLED", "funding_interval_status": "UNKNOWN",
        }],
    )
    for dt_q, exp_rate in [
        (datetime(2026, 12, 1, 7, 35, tzinfo=timezone.utc), Decimal("0.0001")),
        (datetime(2026, 12, 1, 7, 50, tzinfo=timezone.utc), Decimal("0.0002")),
        (datetime(2026, 12, 1, 7, 58, tzinfo=timezone.utc), Decimal("0.0003")),
    ]:
        rows = st.query_point_in_time(
            exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="unknown",
            decision_time=dt_q, actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.OBSERVED_AS_OF,
        )
        ind = [r for r in rows if r["rate_kind"] == "INDICATIVE"]
        set_r = [r for r in rows if r["rate_kind"] == "SETTLED"]
        assert len(ind) == 1 and Decimal(str(ind[0]["funding_rate"])) == exp_rate
        assert set_r == []

    # 08:00:05 received -> visible at 08:00:05, hidden under research_as_of / data_cutoff = 08:00:00
    assert [r for r in st.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="unknown",
        decision_time=datetime(2026, 12, 1, 8, 1, tzinfo=timezone.utc),
        research_as_of=t_target, actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.OBSERVED_AS_OF,
    ) if r["rate_kind"] == "SETTLED"] == []
    assert [r for r in st.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="unknown",
        decision_time=datetime(2026, 12, 1, 8, 1, tzinfo=timezone.utc),
        data_cutoff=t_target, actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.OBSERVED_AS_OF,
    ) if r["rate_kind"] == "SETTLED"] == []
    vis = [r for r in st.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="unknown",
        decision_time=t_target + timedelta(seconds=5),
        actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.OBSERVED_AS_OF,
    ) if r["rate_kind"] == "SETTLED"]
    assert len(vis) == 1 and Decimal(str(vis[0]["funding_rate"])) == Decimal("0.0004")


def test_r6_ev_03_shared_factory_two_adapters_request_budget_blocks_http() -> None:
    """FINAL-P1-01: 两个正式适配器共享 get_shared_rate_limiter()，耗尽次数预算后零新增 HTTP。"""
    reset_shared_rate_limiters_for_test()
    t0 = [datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)]
    lim = get_shared_rate_limiter("binance", max_requests_per_minute=2, clock_fn=lambda: t0[0])
    lim.max_block_seconds = 0.0
    calls = {"n": 0}

    def handler(req: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        return httpx.Response(200, json=[])

    ad1 = BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: t0[0], rate_limiter=lim)
    ad2 = BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: t0[0], rate_limiter=lim)
    ad1.fetch_funding_rate_history(symbol="BTCUSDT")
    ad2.fetch_funding_rate_history(symbol="ETHUSDT")
    assert calls["n"] == 2
    with pytest.raises(ExchangeRateLimitError):
        ad1.fetch_funding_rate_history(symbol="SOLUSDT")
    assert calls["n"] == 2


def test_r6_ev_04_cross_month_exact_field_by_field_recomputation() -> None:
    """GROUP C / FINAL-P0-03-F: 跨 UTC 日/月正反序输入，逐字段精确比较规范化 ID、版本、价格、数量与费用。"""
    t0 = datetime(2026, 11, 30, 16, 0, tzinfo=timezone.utc)
    t1 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    evs = [
        FundingSettlementEvent("binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=5), "SETTLED", Decimal("0.0001"), Decimal("90000"), "mark_price", t0, "EXT_0", "r0:v1", "OBSERVED_LIVE", 1),
        FundingSettlementEvent("binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t1, t1 + timedelta(seconds=5), "SETTLED", Decimal("-0.0002"), Decimal("91000"), "mark_price", t1, "EXT_1", "r1:v1", "OBSERVED_LIVE", 1),
        FundingSettlementEvent("binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t2, t2 + timedelta(seconds=5), "SETTLED", Decimal("0.0001"), Decimal("92000"), "mark_price", t2, "EXT_2", "r2:v1", "OBSERVED_LIVE", 1),
    ]
    snaps = [
        FundingPositionSnapshot("s0", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT"),
        FundingPositionSnapshot("s1", t1 - timedelta(minutes=1), Decimal("-0.5"), "SHORT", exchange="binance", market_type="perp", symbol="BTCUSDT"),
        FundingPositionSnapshot("s2", t2 - timedelta(minutes=1), Decimal("0"), "FLAT", exchange="binance", market_type="perp", symbol="BTCUSDT"),
    ]
    c1, c2 = FundingCashflowCalculator(), FundingCashflowCalculator()
    out1 = c1.calculate_series(events=evs, position_snapshots=snaps, context_id="cmp")
    out2 = c2.calculate_series(events=list(reversed(evs)), position_snapshots=list(reversed(snaps)), context_id="cmp")
    assert len(out1) == len(out2) == 3
    for (r1, _), (r2, _) in zip(out1, out2):
        assert r1.funding_event_id == r2.funding_event_id and not r1.funding_event_id.startswith("EXT_")
        assert r1.funding_revision_num == r2.funding_revision_num
        assert r1.funding_revision_id == r2.funding_revision_id
        assert r1.price_evidence_id == r2.price_evidence_id
        assert r1.price_revision_id == r2.price_revision_id
        assert r1.position_snapshot_identity == r2.position_snapshot_identity
        assert r1.signed_quantity == r2.signed_quantity
        assert r1.settlement_reference_price == r2.settlement_reference_price
        assert r1.funding_rate == r2.funding_rate
        assert r1.funding_cashflow == r2.funding_cashflow
        assert r1.calculation_mode == r2.calculation_mode
        assert r1.calculation_status == r2.calculation_status
        assert r1.assumption_flags == r2.assumption_flags
    # 离线 Fixture 确定性预期: (-1*90000*0.0001) + (-(-0.5)*91000*(-0.0002)) + 0 = -9.0 + (-9.1) = -18.10
    assert c1.total_applied_cashflow() == Decimal("-18.10")
    assert c2.total_applied_cashflow() == Decimal("-18.10")
