"""PHASE 2.5 FIRST INDEPENDENT SOURCE REVIEW 专项回归矩阵 (DERIV-R1-01 ~ DERIV-R1-18)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole, DataZone, SecurityViolationError
from data.collectors.base import initialize_trusted_data_store
from data.collectors.binance import BinancePublicAdapter
from data.collectors.ingestion import MarketIngestionService
from data.collectors.rate_limiter import SharedWeightRateLimiter
from data.contracts import DataConflictError, DataContractError, validate_market_row
from data.derivatives import (
    FundingCashflowCalculator,
    FundingCostEligibility,
    FundingHistoryPaginator,
    FundingPositionSnapshot,
    FundingScheduleRecord,
    FundingScheduleResolver,
    FundingSettlementEvent,
    OpenInterestRecord,
    resample_oi_state,
)
from data.derivatives.funding import compute_funding_economic_event_id
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode


def _setup(tmp_path: Path, name: str):
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return st, MarketIngestionService(st)


def _ev(
    eid: str,
    rev_num: int,
    rev_id: str,
    rate: str,
    *,
    st: datetime,
    px: str | None = "10000",
    px_src: str | None = "mark_price",
    px_time: datetime | None = None,
    avail: datetime | None = None,
    symbol: str = "BTCUSDT",
    rkind: str = "SETTLED",
    basis: str = "OBSERVED_LIVE",
) -> FundingSettlementEvent:
    return FundingSettlementEvent(
        exchange="binance",
        market_type="perp",
        symbol=symbol,
        contract_type="LINEAR_USDT_PERP",
        settlement_time=st,
        information_available_time=avail or (st + timedelta(seconds=5)),
        rate_kind=rkind,
        settled_funding_rate=Decimal(rate),
        settlement_reference_price=Decimal(px) if px is not None else None,
        settlement_price_source=px_src,
        settlement_price_time=px_time if px_time is not None else (st if px_src is not None else None),
        funding_event_identity=eid,
        funding_revision_id=rev_id,
        funding_revision_num=rev_num,
        availability_basis=basis,
    )


def test_deriv_r1_01_caller_param_never_becomes_confirmed() -> None:
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    ms = lambda d: int(d.timestamp() * 1000)

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/fapi/v1/fundingRate":
            return httpx.Response(200, json=[{"symbol": "BTCUSDT", "fundingRate": "0.0001", "fundingTime": ms(t0)}])
        if req.url.path == "/fapi/v1/premiumIndex":
            return httpx.Response(200, json={"symbol": "BTCUSDT", "markPrice": "90100.0", "indexPrice": "90000.0", "lastFundingRate": "0.00015", "nextFundingTime": ms(t0 + timedelta(hours=8)), "time": ms(t0)})
        return httpx.Response(404)

    ad = BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: t0 + timedelta(seconds=5))
    # Without official resolver, passing funding_interval_hours=8 MUST NOT emit CONFIRMED
    hist = ad.fetch_funding_rate_history(symbol="BTCUSDT", funding_interval_hours=8)
    assert hist[0]["funding_interval_status"] == "UNKNOWN"
    assert hist[0]["funding_interval_hours"] is None

    snap = ad.fetch_current_funding_snapshot(symbol="BTCUSDT", funding_interval_hours=8)
    assert snap["funding_interval_status"] == "UNKNOWN"
    assert snap["funding_interval_hours"] is None

    # With official FundingScheduleResolver -> CONFIRMED
    resolver = FundingScheduleResolver([
        FundingScheduleRecord("binance", "BTCUSDT", 8, datetime(2026, 1, 1, tzinfo=timezone.utc), None, "binance_funding_info", t0, "sv1")
    ])
    hist_ok = ad.fetch_funding_rate_history(symbol="BTCUSDT", schedule_resolver=resolver)
    assert hist_ok[0]["funding_interval_status"] == "CONFIRMED"
    assert hist_ok[0]["funding_interval_hours"] == 8


def test_deriv_r1_02_contract_rejects_invalid_interval_combos() -> None:
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    base = {
        "source": "offline", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "funding_rate", "event_time": t0, "available_time": t0, "received_time": t0 + timedelta(seconds=1),
        "availability_basis": "OBSERVED_LIVE", "data_version": "v1", "is_final": True,
        "funding_rate": "0.0001", "rate_kind": "SETTLED",
    }
    for bad in (
        {"timeframe": "1d", "funding_interval_hours": 8, "funding_interval_status": "CONFIRMED"},
        {"timeframe": "1m", "funding_interval_hours": 1, "funding_interval_status": "CONFIRMED"},
        {"timeframe": "4h", "funding_interval_hours": 8, "funding_interval_status": "CONFIRMED"},
        {"timeframe": "8h", "funding_interval_hours": None, "funding_interval_status": "CONFIRMED"},
    ):
        with pytest.raises(DataContractError):
            validate_market_row("funding_rate", {**base, **bad})


def test_deriv_r1_03_04_05_end_to_end_adapter_to_parquet_pit(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    ms = lambda d: int(d.timestamp() * 1000)

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/fapi/v1/premiumIndex":
            return httpx.Response(200, json={"symbol": "BTCUSDT", "markPrice": "90100.5", "indexPrice": "90000.0", "lastFundingRate": "0.0002", "nextFundingTime": ms(t0 + timedelta(hours=8)), "time": ms(t0)})
        if req.url.path == "/fapi/v1/openInterest":
            return httpx.Response(200, json={"symbol": "BTCUSDT", "openInterest": "1234.5", "time": ms(t0)})
        if req.url.path == "/futures/data/openInterestHist":
            return httpx.Response(200, json=[{"symbol": "BTCUSDT", "sumOpenInterest": "1200.0", "sumOpenInterestValue": "108000000.0", "timestamp": ms(t0)}])
        if req.url.path == "/fapi/v1/time":
            return httpx.Response(200, json={"serverTime": ms(t0 + timedelta(hours=2))})
        if req.url.path in {"/fapi/v1/markPriceKlines", "/fapi/v1/indexPriceKlines"}:
            return httpx.Response(200, json=[[ms(t0), "90000", "90200", "89900", "90100", "0", ms(t0 + timedelta(hours=1)) - 1, "0", 0, "0", "0", "0"]])
        return httpx.Response(404)

    ad = BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: t0 + timedelta(hours=2))
    st, ing = _setup(tmp_path, "e2e_deriv")

    # DERIV-R1-03: Single premiumIndex call produces INDICATIVE, Mark Price, and Index Price -> persisted & PIT-queried
    bundle = ad.fetch_premium_index_bundle(symbol="BTCUSDT")
    ing.ingest_records(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="mark_price", timeframe="snapshot", records=[bundle["mark_price"]])
    ing.ingest_records(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="index_price", timeframe="snapshot", records=[bundle["index_price"]])

    mp_pit = st.query_point_in_time(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="mark_price", timeframe="snapshot", decision_time=t0 + timedelta(hours=3), actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.OBSERVED_AS_OF)
    ip_pit = st.query_point_in_time(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="index_price", timeframe="snapshot", decision_time=t0 + timedelta(hours=3), actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.OBSERVED_AS_OF)
    assert Decimal(mp_pit[0]["mark_price"]) == Decimal("90100.5")
    assert Decimal(ip_pit[0]["index_price"]) == Decimal("90000.0")

    # DERIV-R1-04: Current OI persisted & queried; value stays None when exchange omits it
    oi_snap = ad.fetch_open_interest(symbol="BTCUSDT")
    assert oi_snap["open_interest_value"] is None
    ing.ingest_records(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="open_interest", timeframe="snapshot", records=[oi_snap])
    oi_pit = st.query_point_in_time(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="open_interest", timeframe="snapshot", decision_time=t0 + timedelta(hours=3), actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.OBSERVED_AS_OF)
    assert Decimal(oi_pit[0]["open_interest"]) == Decimal("1234.5")
    oi_hist = ad.fetch_open_interest_hist(symbol="BTCUSDT", period="1h")
    assert Decimal(oi_hist[0]["open_interest_value"]) == Decimal("108000000.0")

    # DERIV-R1-05: Mark/Index reference bars persisted independently from OHLCV
    mk_bars = ad.fetch_mark_price_klines(symbol="BTCUSDT", timeframe="1h")
    ik_bars = ad.fetch_index_price_klines(symbol="BTCUSDT", timeframe="1h")
    ing.ingest_records(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="mark_price", timeframe="1h", records=mk_bars)
    ing.ingest_records(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="index_price", timeframe="1h", records=ik_bars)
    assert len(st.index_store.list_committed_files("binance/perp/BTCUSDT/mark_price/1h")) == 1
    assert len(st.index_store.list_committed_files("binance/perp/BTCUSDT/index_price/1h")) == 1


def test_deriv_r1_07_economic_event_id_stable_across_interval_upgrade() -> None:
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    id_a = compute_funding_economic_event_id(exchange="binance", market_type="perp", symbol="BTCUSDT", settlement_time=t0, economic_event_kind="SETTLED")
    id_b = compute_funding_economic_event_id(exchange="BINANCE", market_type="PERP", symbol="btcusdt", settlement_time=t0, economic_event_kind="SETTLED")
    assert id_a == id_b


def test_deriv_r1_09_10_cashflow_revision_order_and_idempotency() -> None:
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    pos = FundingPositionSnapshot("p1", t0 - timedelta(minutes=5), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")

    # DERIV-R1-09: v1 (-1) -> v2 (-2.5) -> replay old v1 MUST keep -2.5 (delta=0)
    calc = FundingCashflowCalculator()
    _, d1 = calc.apply_or_adjust(event=_ev("e1", 1, "r1", "0.0001", st=t0), position=pos)
    _, d2 = calc.apply_or_adjust(event=_ev("e1", 2, "r2", "0.00025", st=t0), position=pos)
    _, d_old = calc.apply_or_adjust(event=_ev("e1", 1, "r1", "0.0001", st=t0), position=pos)
    assert d1 == Decimal("-1") and d2 == Decimal("-1.5") and d_old == Decimal("0")
    assert calc.total_applied_cashflow() == Decimal("-2.5")

    # Same revision_num different content -> DataConflictError
    with pytest.raises(DataConflictError):
        calc.apply_or_adjust(event=_ev("e1", 2, "r2_bad", "0.0009", st=t0), position=pos)

    # DERIV-R1-10: v2 vs v10 numeric ordering (never string comparison)
    calc_num = FundingCashflowCalculator()
    calc_num.apply_or_adjust(event=_ev("e2", 10, "r10", "0.0003", st=t0), position=pos)
    _, d_v2 = calc_num.apply_or_adjust(event=_ev("e2", 2, "r2", "0.0001", st=t0), position=pos)
    assert d_v2 == Decimal("0")
    assert calc_num.total_applied_cashflow() == Decimal("-3")


def test_deriv_r1_11_12_13_eligibility_timing_and_naive_datetime() -> None:
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    calc = FundingCashflowCalculator()

    # Naive datetime rejected
    with pytest.raises(DataContractError):
        _ev("en", 1, "r1", "0.0001", st=datetime(2026, 12, 1, 8, 0))

    # DERIV-R1-11: Future position (08:05 for 08:00 settlement) rejected
    fut_pos = FundingPositionSnapshot("pf", t0 + timedelta(minutes=5), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
    assert calc.calculate_single(event=_ev("e1", 1, "r1", "0.0001", st=t0), position=fut_pos).calculation_status == FundingCostEligibility.FUTURE_POSITION

    # Missing position evidence without explicit opening_position_flat=True -> MISSING_POSITION_EVIDENCE
    res_series = calc.calculate_series(events=[_ev("e1", 1, "r1", "0.0001", st=t0)], position_snapshots=[])
    assert res_series[0][0].calculation_status == FundingCostEligibility.MISSING_POSITION_EVIDENCE

    # DERIV-R1-12: Missing price source, wrong symbol, invalid accounting_recorded_time
    ok_pos = FundingPositionSnapshot("p1", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
    assert calc.calculate_single(event=_ev("e1", 1, "r1", "0.0001", st=t0, px_src=None), position=ok_pos).calculation_status == FundingCostEligibility.MISSING_REFERENCE_PRICE
    wrong_sym_pos = FundingPositionSnapshot("pe", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="ETHUSDT")
    assert calc.calculate_single(event=_ev("e1", 1, "r1", "0.0001", st=t0), position=wrong_sym_pos).calculation_status == FundingCostEligibility.INSTRUMENT_MISMATCH
    assert calc.calculate_single(event=_ev("e1", 1, "r1", "0.0001", st=t0, avail=t0 + timedelta(minutes=5)), position=ok_pos, accounting_recorded_time=t0).calculation_status == FundingCostEligibility.INVALID_TIMING

    # DERIV-R1-13: POST_HOC_RECONSTRUCTION keeps assumption flag
    unv_res = calc.calculate_single(
        event=_ev("eu", 1, "ru", "0.0001", st=t0, basis="UNVERIFIED_FINAL_ONLY"),
        position=ok_pos,
        calculation_mode="POST_HOC_RECONSTRUCTION",
    )
    assert unv_res.calculation_status == FundingCostEligibility.COMPUTABLE
    assert "POST_HOC_UNVERIFIED_COST_RECONSTRUCTION" in unv_res.assumption_flags


def test_deriv_r1_14_17_18_pagination_max_pages_oi_guards_and_isolation() -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    # DERIV-R1-14: max_pages reached before end_time reports MAX_PAGES_REACHED (NOT REACHED_END)
    pag = FundingHistoryPaginator(
        fetch_page_fn=lambda *, symbol, start_time, end_time, limit: [{"symbol": "BTCUSDT", "rate_kind": "SETTLED", "event_time": start_time, "funding_rate": "0.0001"}],
        max_pages=2,
    )
    res_mp = pag.fetch_range(symbol="BTCUSDT", start_time=t0, end_time=t0 + timedelta(hours=24))
    assert res_mp["stop_reason"] == "MAX_PAGES_REACHED"
    assert res_mp["next_cursor"] is not None

    # DERIV-R1-17: Mixed symbol / UNVERIFIED rejected in strict OI resampling
    oi_btc = OpenInterestRecord(source="s", exchange="binance", symbol="BTCUSDT", event_time=t0, observed_time=t0, available_time=t0, received_time=t0, availability_basis="OBSERVED_LIVE", open_interest="10", open_interest_unit="BASE")
    oi_eth = OpenInterestRecord(source="s", exchange="binance", symbol="ETHUSDT", event_time=t0, observed_time=t0, available_time=t0, received_time=t0, availability_basis="OBSERVED_LIVE", open_interest="10", open_interest_unit="BASE")
    oi_unv = OpenInterestRecord(source="s", exchange="binance", symbol="BTCUSDT", event_time=t0, observed_time=t0, available_time=t0, received_time=t0, availability_basis="UNVERIFIED_FINAL_ONLY", open_interest="10", open_interest_unit="BASE")
    with pytest.raises(ValueError):
        resample_oi_state([oi_btc, oi_eth], bucket_start=t0, bucket_end=t0 + timedelta(hours=1), decision_time=t0 + timedelta(hours=1))
    with pytest.raises(ValueError):
        resample_oi_state([oi_unv], bucket_start=t0, bucket_end=t0 + timedelta(hours=1), decision_time=t0 + timedelta(hours=1), strict_pit=True)

    # DERIV-R1-18: Fresh calculator instance produces identical per-event results and independent contexts
    pos = FundingPositionSnapshot("p1", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
    ev1 = _ev("x1", 1, "rx1", "0.00012345", st=t0)
    c_a = FundingCashflowCalculator()
    c_b = FundingCashflowCalculator()
    r_a, _ = c_a.apply_or_adjust(event=ev1, position=pos)
    r_b, _ = c_b.apply_or_adjust(event=ev1, position=pos)
    assert r_a == r_b
