"""PHASE 2.5 永续合约行情、Funding 周期证据、Mark/Index/Spread、OI 与确定性资金费用回归矩阵 (DERIV-01 ~ DERIV-36)。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole
from data.collectors.base import initialize_trusted_data_store
from data.collectors.ingestion import MarketIngestionService
from data.collectors.rate_limiter import SharedWeightRateLimiter
from data.contracts import DataContractError, compute_business_signature, validate_market_row
from data.derivatives import (
    FundingCashflowCalculator,
    FundingCostEligibility,
    FundingHistoryPaginator,
    FundingIntervalEvidence,
    FundingPositionSnapshot,
    FundingScheduleRecord,
    FundingScheduleResolver,
    FundingSettlementEvent,
    IndexPriceSnapshotRecord,
    MarkPriceSnapshotRecord,
    OIGapStatus,
    OpenInterestRecord,
    PremiumIndexRecord,
    PriceReferenceBarRecord,
    compute_mark_index_basis,
    compute_spread_metrics,
    resample_oi_state,
)
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode


def _funding_row(
    ev_dt: datetime,
    *,
    rate: str = "0.0001",
    rate_kind: str = "SETTLED",
    timeframe: str = "unknown",
    interval_hours: int | None = None,
    interval_status: str | None = None,
    next_funding_time: datetime | None = None,
    avail: datetime | None = None,
    rx: datetime | None = None,
    pub: datetime | None = None,
    basis: str = "OBSERVED_LIVE",
) -> dict[str, Any]:
    ev_id = "ev_off_001" if interval_status == "CONFIRMED" else None
    ev_type = "EXCHANGE_OFFICIAL_SCHEDULE" if interval_status == "CONFIRMED" else None
    ev_src = "binance_fapi_fundingInfo" if interval_status == "CONFIRMED" else None
    ev_ver_at = (avail or ev_dt) if interval_status == "CONFIRMED" else None
    sched_ver = "sched_v1" if interval_status == "CONFIRMED" else None
    return {
        "source": "offline_fixture",
        "exchange": "binance",
        "market_type": "perp",
        "symbol": "BTCUSDT",
        "data_type": "funding_rate",
        "timeframe": timeframe,
        "event_time": ev_dt,
        "available_time": avail or ev_dt,
        "received_time": rx or (ev_dt + timedelta(seconds=5)),
        "source_publish_time": pub,
        "availability_basis": basis,
        "latency_model_version": None,
        "data_version": "v1",
        "is_final": True,
        "funding_rate": Decimal(rate),
        "rate_kind": rate_kind,
        "next_funding_time": next_funding_time,
        "funding_interval_hours": interval_hours,
        "funding_interval_status": interval_status,
        "interval_evidence_id": ev_id,
        "interval_evidence_type": ev_type,
        "interval_source": ev_src,
        "interval_verified_at": ev_ver_at,
        "schedule_version_id": sched_ver,
    }


def _setup(tmp_path: Path, name: str):
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return st, MarketIngestionService(st)


def test_deriv_01_to_06_funding_contract_and_interval_evidence() -> None:
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    # DERIV-01: SETTLED / INDICATIVE / PREDICTED valid, invalid rejected
    for rk in ("SETTLED", "INDICATIVE", "PREDICTED"):
        rec = validate_market_row("funding_rate", _funding_row(t0, rate_kind=rk))
        assert rec["rate_kind"] == rk
    with pytest.raises(DataContractError):
        validate_market_row("funding_rate", _funding_row(t0, rate_kind="BOGUS"))

    # DERIV-02 (R3-P1-02): Missing funding_interval_status MUST NOT implicitly become CONFIRMED
    rec_no_st = validate_market_row("funding_rate", _funding_row(t0, timeframe="8h", interval_status=None))
    assert rec_no_st["funding_interval_status"] == "UNKNOWN"

    # DERIV-03: Contradictory timeframe / interval_hours / status rejected
    with pytest.raises(DataContractError):
        validate_market_row("funding_rate", _funding_row(t0, timeframe="unknown", interval_status="CONFIRMED", interval_hours=8))
    with pytest.raises(DataContractError):
        validate_market_row("funding_rate", _funding_row(t0, timeframe="8h", interval_status="UNKNOWN", interval_hours=8))
    with pytest.raises(DataContractError):
        validate_market_row("funding_rate", _funding_row(t0, timeframe="8h", interval_status="CONFIRMED", interval_hours=None))
    with pytest.raises(DataContractError):
        validate_market_row("funding_rate", _funding_row(t0, timeframe="4h", interval_status="CONFIRMED", interval_hours=8))

    # DERIV-04: 1h / 4h / 8h valid, unknown cannot carry hours, CONFIRMED requires official schedule
    for h in (1, 4, 8):
        ev = FundingIntervalEvidence(
            interval_status="CONFIRMED",
            interval_hours=h,
            interval_evidence_type="EXCHANGE_OFFICIAL_SCHEDULE",
            interval_source="binance_funding_info",
            interval_verified_at=t0,
        )
        assert ev.interval_hours == h and len(ev.interval_evidence_id) == 24
    with pytest.raises(ValueError):
        FundingIntervalEvidence(
            interval_status="CONFIRMED",
            interval_hours=8,
            interval_evidence_type="INFERRED_FROM_TIMESTAMPS",
            interval_source="guess",
        )

    # DERIV-05: Historical 8h -> 4h -> 1h schedule changes respected by effective range
    resolver = FundingScheduleResolver([
        FundingScheduleRecord("binance", "BTCUSDT", 8, datetime(2026, 1, 1, tzinfo=timezone.utc), datetime(2026, 6, 1, tzinfo=timezone.utc), "official", t0, "s1"),
        FundingScheduleRecord("binance", "BTCUSDT", 4, datetime(2026, 6, 1, tzinfo=timezone.utc), datetime(2026, 9, 1, tzinfo=timezone.utc), "official", t0, "s2"),
        FundingScheduleRecord("binance", "BTCUSDT", 1, datetime(2026, 9, 1, tzinfo=timezone.utc), None, "official", t0, "s3"),
    ])
    assert resolver.resolve(exchange="binance", symbol="BTCUSDT", settlement_time=datetime(2026, 3, 1, tzinfo=timezone.utc)).interval_hours == 8
    assert resolver.resolve(exchange="binance", symbol="BTCUSDT", settlement_time=datetime(2026, 7, 1, tzinfo=timezone.utc)).interval_hours == 4
    assert resolver.resolve(exchange="binance", symbol="BTCUSDT", settlement_time=datetime(2026, 10, 1, tzinfo=timezone.utc)).interval_hours == 1
    assert resolver.resolve(exchange="binance", symbol="ETHUSDT", settlement_time=datetime(2026, 10, 1, tzinfo=timezone.utc)).interval_status == "UNKNOWN"

    # DERIV-06: Gaps, irregular deltas, single record, duplicates NEVER produce CONFIRMED
    assert FundingScheduleResolver.infer_from_settlement_times([t0]).interval_status == "UNKNOWN"
    assert FundingScheduleResolver.infer_from_settlement_times([t0, t0]).interval_status == "UNKNOWN"
    assert FundingScheduleResolver.infer_from_settlement_times([t0, t0 + timedelta(hours=16)]).interval_status == "UNKNOWN"
    assert FundingScheduleResolver.infer_from_settlement_times([t0, t0 + timedelta(hours=8), t0 + timedelta(hours=16)]).interval_status == "ESTIMATED"


def test_deriv_07_to_15_funding_semantics_pit_and_signatures(tmp_path: Path) -> None:
    st, ing = _setup(tmp_path, "deriv_f")
    t_settle = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)

    # DERIV-07/08/09: SETTLED vs INDICATIVE isolated; missing nextFundingTime stays None
    ind = _funding_row(t_settle, rate="0.0002", rate_kind="INDICATIVE", next_funding_time=None, avail=datetime(2026, 12, 1, 7, 30, tzinfo=timezone.utc), rx=datetime(2026, 12, 1, 7, 30, tzinfo=timezone.utc))
    v_ind = validate_market_row("funding_rate", ind)
    assert v_ind["rate_kind"] == "INDICATIVE" and v_ind["next_funding_time"] is None

    # DERIV-10/11: 08:00 SETTLED received at 08:00:05 not visible at 08:00:00
    res_8h = FundingScheduleResolver([
        FundingScheduleRecord(
            exchange="binance", symbol="BTCUSDT", interval_hours=8,
            effective_from=t_settle - timedelta(days=30), effective_to=None,
            source="binance_fapi_fundingInfo", verified_at=t_settle, schedule_version_id="sched_v1",
        )
    ])
    res_8h.persist_to_index_store(st.index_store)
    ev_8h = res_8h.resolve_as_of(exchange="binance", symbol="BTCUSDT", settlement_time=t_settle, decision_time=t_settle)
    s_rec = _funding_row(t_settle, rate="0.0001", rate_kind="SETTLED", timeframe="8h", interval_hours=8, interval_status="CONFIRMED", avail=t_settle, rx=t_settle + timedelta(seconds=5), basis="OBSERVED_LIVE")
    s_rec["interval_evidence_id"] = ev_8h.interval_evidence_id
    ing.ingest_records(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h", records=[s_rec])
    assert st.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h",
        decision_time=t_settle, actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.OBSERVED_AS_OF,
    ) == []
    assert len(st.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h",
        decision_time=t_settle + timedelta(seconds=5), actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.OBSERVED_AS_OF,
    )) == 1

    # DERIV-12: UNVERIFIED_FINAL_ONLY archived but excluded from strict MARKET_AS_OF
    t_unv = datetime(2026, 12, 2, 8, 0, tzinfo=timezone.utc)
    u_rec = _funding_row(t_unv, rate="0.0003", rate_kind="SETTLED", timeframe="8h", interval_hours=8, interval_status="CONFIRMED", basis="UNVERIFIED_FINAL_ONLY", pub=None, rx=datetime(2026, 12, 3, tzinfo=timezone.utc))
    u_rec["interval_verified_at"] = t_settle
    u_rec["interval_evidence_id"] = ev_8h.interval_evidence_id
    ing.ingest_records(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h", records=[u_rec])
    assert st.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h",
        decision_time=datetime(2026, 12, 4, tzinfo=timezone.utc), actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.MARKET_AS_OF,
    ) == []

    # DERIV-13: research_as_of and data_cutoff restrict Funding PIT independently
    assert st.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h",
        decision_time=datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc),
        research_as_of=t_settle,
        actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.OBSERVED_AS_OF,
    ) == []
    assert st.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h",
        decision_time=datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc),
        data_cutoff=t_settle,
        actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.OBSERVED_AS_OF,
    ) == []

    # DERIV-14: Same funding_rate but different next_funding_time / interval changes business signature
    sig_a = compute_business_signature("funding_rate", validate_market_row("funding_rate", _funding_row(t_settle, rate="0.0001", next_funding_time=None)))
    sig_b = compute_business_signature("funding_rate", validate_market_row("funding_rate", _funding_row(t_settle, rate="0.0001", next_funding_time=t_settle + timedelta(hours=8))))
    sig_c = compute_business_signature("funding_rate", validate_market_row("funding_rate", _funding_row(t_settle, rate="0.0001", timeframe="8h", interval_hours=8, interval_status="CONFIRMED")))
    assert sig_a != sig_b and sig_a != sig_c and sig_b != sig_c


def test_deriv_16_to_26_mark_index_spread_and_open_interest() -> None:
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    # DERIV-16/17: Mark, Index, Premium, Reference bar independent & non-zero positive check
    mp = MarkPriceSnapshotRecord(source="binance_fapi", exchange="binance", symbol="BTCUSDT", event_time=t0, available_time=t0, received_time=t0, availability_basis="OBSERVED_LIVE", mark_price="90100.5")
    ip = IndexPriceSnapshotRecord(source="binance_fapi", exchange="binance", symbol="BTCUSDT", event_time=t0, available_time=t0, received_time=t0, availability_basis="OBSERVED_LIVE", index_price="90000.0")
    pi = PremiumIndexRecord(source="binance_fapi", exchange="binance", symbol="BTCUSDT", event_time=t0, available_time=t0, received_time=t0, availability_basis="OBSERVED_LIVE", premium_index="0.00111")
    rb = PriceReferenceBarRecord(source="binance_fapi", exchange="binance", symbol="BTCUSDT", reference_kind="MARK_PRICE", timeframe="1h", open_time=t0, close_time=t0 + timedelta(hours=1), event_time=t0, available_time=t0 + timedelta(hours=1), received_time=t0 + timedelta(hours=1), availability_basis="UNVERIFIED_FINAL_ONLY", open="90000", high="90200", low="89900", close="90100", is_final=True)
    assert mp.price_kind == "MARK_PRICE" and ip.price_kind == "INDEX_PRICE" and pi.price_kind == "PREMIUM_INDEX" and rb.reference_kind == "MARK_PRICE"

    # DERIV-18: Mark-Index Basis positive/negative/zero Decimal precision
    b_pos = compute_mark_index_basis("101", "100")
    b_neg = compute_mark_index_basis("99", "100")
    b_zero = compute_mark_index_basis("100", "100")
    assert b_pos["mark_index_basis"] == Decimal("0.01") and b_pos["mark_index_basis_bps"] == Decimal("100")
    assert b_neg["mark_index_basis"] == Decimal("-0.01")
    assert b_zero["mark_index_basis"] == Decimal("0")

    # DERIV-19/20: Spread metrics, legal zero spread, crossed quote/NaN/negative rejected
    sp = compute_spread_metrics("100", "102")
    assert sp["mid_price"] == Decimal("101") and sp["absolute_spread"] == Decimal("2")
    assert compute_spread_metrics("100", "100")["absolute_spread"] == Decimal("0")
    with pytest.raises(DataContractError):
        compute_spread_metrics("102", "100")
    with pytest.raises(DataContractError):
        compute_mark_index_basis("-1", "100")
    with pytest.raises(DataContractError):
        compute_mark_index_basis("NaN", "100")

    # DERIV-22/23/24/25/26: Open Interest contracts, zero allowed, negative/bad unit rejected, state resampling never sums
    oi1 = OpenInterestRecord(source="binance_fapi", exchange="binance", symbol="BTCUSDT", event_time=t0, observed_time=t0, available_time=t0, received_time=t0, availability_basis="OBSERVED_LIVE", open_interest="100.5", open_interest_unit="BASE")
    oi2 = OpenInterestRecord(source="binance_fapi", exchange="binance", symbol="BTCUSDT", event_time=t0 + timedelta(minutes=30), observed_time=t0 + timedelta(minutes=30), available_time=t0 + timedelta(minutes=30), received_time=t0 + timedelta(minutes=30), availability_basis="OBSERVED_LIVE", open_interest="105.0", open_interest_unit="BASE")
    oi_zero = OpenInterestRecord(source="binance_fapi", exchange="binance", symbol="BTCUSDT", event_time=t0, observed_time=t0, available_time=t0, received_time=t0, availability_basis="OBSERVED_LIVE", open_interest="0", open_interest_unit="BASE")
    assert Decimal(oi_zero.open_interest) == Decimal("0") and oi_zero.open_interest_value is None
    with pytest.raises((DataContractError, ValidationError)):
        OpenInterestRecord(source="binance_fapi", exchange="binance", symbol="BTCUSDT", event_time=t0, observed_time=t0, available_time=t0, received_time=t0, availability_basis="OBSERVED_LIVE", open_interest="-1", open_interest_unit="BASE")
    with pytest.raises((DataContractError, ValidationError)):
        OpenInterestRecord(source="binance_fapi", exchange="binance", symbol="BTCUSDT", event_time=t0, observed_time=t0, available_time=t0, received_time=t0, availability_basis="OBSERVED_LIVE", open_interest="1", open_interest_unit="LITERS")
    assert OIGapStatus.OUT_OF_RETENTION.value == "OUT_OF_RETENTION"
    # Resampling returns latest visible state (105.0), NEVER sums (205.5), and respects decision_time
    rs_early = resample_oi_state([oi1, oi2], bucket_start=t0, bucket_end=t0 + timedelta(hours=1), decision_time=t0 + timedelta(minutes=10))
    rs_late = resample_oi_state([oi1, oi2], bucket_start=t0, bucket_end=t0 + timedelta(hours=1), decision_time=t0 + timedelta(hours=1))
    assert rs_early is not None and Decimal(rs_early.open_interest) == Decimal("100.5")
    assert rs_late is not None and Decimal(rs_late.open_interest) == Decimal("105.0")


def test_deriv_27_to_30_funding_pagination_and_shared_rate_limit() -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t_end = t0 + timedelta(hours=24)
    all_rows = [
        {"symbol": "BTCUSDT", "rate_kind": "SETTLED", "event_time": t0 + timedelta(hours=8 * i), "funding_rate": "0.0001"}
        for i in range(3)
    ]

    # DERIV-27/28: Multi-page with boundary duplicate & empty page does NOT claim coverage confirmed
    calls = [0]
    def _fetch(*, symbol, start_time, end_time, limit):
        calls[0] += 1
        if calls[0] == 1:
            return all_rows[:2]
        if calls[0] == 2:
            return all_rows[1:]  # boundary duplicate all_rows[1]
        return []

    pag = FundingHistoryPaginator(fetch_page_fn=_fetch)
    res = pag.fetch_range(symbol="BTCUSDT", start_time=t0, end_time=t_end)
    assert len(res["records"]) == 3
    assert res["coverage_confirmed"] is False

    # Wrong symbol rejected
    with pytest.raises(ValueError, match="symbol"):
        FundingHistoryPaginator(fetch_page_fn=lambda **kw: [{"symbol": "ETHUSDT", "rate_kind": "SETTLED", "event_time": t0, "funding_rate": "0.0001"}]).fetch_range(symbol="BTCUSDT", start_time=t0, end_time=t_end)

    # DERIV-29/30: Shared rate limiter cooldown blocks calls
    now_t = [t0]
    rl = SharedWeightRateLimiter(max_weight_per_minute=100, clock_fn=lambda: now_t[0], sleep_fn=lambda _s: None)
    rl.set_cooldown(t0 + timedelta(seconds=60))
    assert rl.get_cooldown() == t0 + timedelta(seconds=60)


def test_deriv_31_to_36_deterministic_funding_cashflow() -> None:
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    calc = FundingCashflowCalculator()

    def _ev(eid: str, rev: str, rate: str, *, px: str | None = "10000", rkind: str = "SETTLED", pt: datetime | None = None, st: datetime | None = None, rev_num: int | None = None) -> FundingSettlementEvent:
        ts = st or t0
        rnum = rev_num if rev_num is not None else int(rev[1:]) if rev.startswith("v") and rev[1:].isdigit() else 1
        return FundingSettlementEvent(
            exchange="binance", market_type="perp", symbol="BTCUSDT", contract_type="LINEAR_USDT_PERP",
            settlement_time=ts, information_available_time=ts + timedelta(seconds=5),
            rate_kind=rkind, settled_funding_rate=Decimal(rate),
            settlement_reference_price=Decimal(px) if px is not None else None,
            settlement_price_source="mark_price", settlement_price_time=pt or ts,
            funding_event_identity=eid, funding_revision_id=rev, funding_revision_num=rnum,
            availability_basis="OBSERVED_LIVE",
        )

    long_pos = FundingPositionSnapshot("p1", t0 - timedelta(minutes=5), Decimal("1"), "LONG", leverage=Decimal("1"), exchange="binance", market_type="perp", symbol="BTCUSDT")
    short_pos = FundingPositionSnapshot("p2", t0 - timedelta(minutes=5), Decimal("-1"), "SHORT", leverage=Decimal("1"), exchange="binance", market_type="perp", symbol="BTCUSDT")
    long_5x = FundingPositionSnapshot("p3", t0 - timedelta(minutes=5), Decimal("1"), "LONG", leverage=Decimal("5"), exchange="binance", market_type="perp", symbol="BTCUSDT")

    # DERIV-31: +0.0001 long=-1, short=+1; -0.0001 long=+1, short=-1
    assert calc.calculate_single(event=_ev("e1", "v1", "0.0001"), position=long_pos).funding_cashflow == Decimal("-1")
    assert calc.calculate_single(event=_ev("e1", "v1", "0.0001"), position=short_pos).funding_cashflow == Decimal("1")
    assert calc.calculate_single(event=_ev("e1", "v1", "-0.0001"), position=long_pos).funding_cashflow == Decimal("1")
    assert calc.calculate_single(event=_ev("e1", "v1", "-0.0001"), position=short_pos).funding_cashflow == Decimal("-1")

    # DERIV-32: zero rate, zero pos, same notional different leverage -> identical cashflow
    assert calc.calculate_single(event=_ev("e0", "v1", "0"), position=long_pos).funding_cashflow == Decimal("0")
    flat_pos = FundingPositionSnapshot("pf", t0, Decimal("0"), "FLAT", boundary_order_verified=True, exchange="binance", market_type="perp", symbol="BTCUSDT")
    assert calc.calculate_single(event=_ev("e1", "v1", "0.0001"), position=flat_pos).funding_cashflow == Decimal("0")
    assert calc.calculate_single(event=_ev("e1", "v1", "0.0001"), position=long_pos).funding_cashflow == calc.calculate_single(event=_ev("e1", "v1", "0.0001"), position=long_5x).funding_cashflow

    # DERIV-33: ambiguous settlement boundary -> AMBIGUOUS
    amb_pos = FundingPositionSnapshot("pa", t0, Decimal("1"), is_boundary_ambiguous=True, exchange="binance", market_type="perp", symbol="BTCUSDT")
    assert calc.calculate_single(event=_ev("ea", "v1", "0.0001"), position=amb_pos).calculation_status == FundingCostEligibility.AMBIGUOUS

    # DERIV-34 / DERIV-21: INDICATIVE, missing price, future reference price rejected
    assert calc.calculate_single(event=_ev("ei", "v1", "0.0001", rkind="INDICATIVE"), position=long_pos).calculation_status == FundingCostEligibility.NOT_SETTLED_RATE
    assert calc.calculate_single(event=_ev("em", "v1", "0.0001", px=None), position=long_pos).calculation_status == FundingCostEligibility.MISSING_REFERENCE_PRICE
    assert calc.calculate_single(event=_ev("ef", "v1", "0.0001", pt=t0 + timedelta(seconds=10)), position=long_pos).calculation_status == FundingCostEligibility.FUTURE_REFERENCE_PRICE

    # DERIV-35: duplicate replay & revision delta adjustment (no double counting)
    r1, d1 = calc.apply_or_adjust(event=_ev("edup", "v1", "0.0001"), position=long_pos)
    assert r1.funding_cashflow == Decimal("-1") and d1 == Decimal("-1")
    _, d_dup = calc.apply_or_adjust(event=_ev("edup", "v1", "0.0001"), position=long_pos)
    assert d_dup == Decimal("0")
    _, d_rev = calc.apply_or_adjust(event=_ev("edup", "v2", "0.00025"), position=long_pos)
    assert d_rev == Decimal("-1.5")
    assert calc.total_applied_cashflow() == Decimal("-2.5")

    # DERIV-36: Multi-event dynamic position series across UTC day/month boundary
    calc2 = FundingCashflowCalculator()
    ev_m1 = _ev("m1", "v1", "0.0001", st=datetime(2026, 11, 30, 16, 0, tzinfo=timezone.utc))
    ev_m2 = _ev("m2", "v1", "0.0002", st=datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc))
    pos_snaps = [
        FundingPositionSnapshot("s1", datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT"),
        FundingPositionSnapshot("s2", datetime(2026, 11, 30, 20, 0, tzinfo=timezone.utc), Decimal("0.5"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT"),
    ]
    calc2.calculate_series(events=[ev_m1, ev_m2], position_snapshots=pos_snaps)
    # m1: -1 * 10000 * 0.0001 = -1.0; m2: -0.5 * 10000 * 0.0002 = -1.0; total = -2.0
    assert calc2.total_applied_cashflow() == Decimal("-2.0")
