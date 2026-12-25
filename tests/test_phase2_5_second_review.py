"""PHASE 2.5 Second Independent Incremental Source Review 回归测试（DERIV-R2-01 ~ DERIV-R2-16）。"""

from __future__ import annotations

import subprocess
import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole
from data.collectors.base import initialize_trusted_data_store
from data.collectors.binance import BinancePublicAdapter
from data.collectors.ingestion import MarketIngestionService
from data.collectors.rate_limiter import SharedWeightRateLimiter
from data.contracts import (
    ARROW_SCHEMAS,
    DataConflictError,
    DataContractError,
    compute_business_signature,
    funding_signatures_equivalent,
    is_legacy_funding_signature,
    validate_market_row,
)
from data.derivatives import (
    DerivativesBackfillService,
    FundingCashflowCalculator,
    FundingCostEligibility,
    FundingIntervalEvidence,
    FundingPositionSnapshot,
    FundingScheduleRecord,
    FundingScheduleResolver,
    FundingSettlementEvent,
    FundingSettlementEventFactory,
    OpenInterestRecord,
    resample_oi_state,
)
from data.historical.downloader import BackfillCheckpointStore
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode


def _setup(tmp_path: Path, name: str) -> tuple[DuckDBParquetStore, MarketIngestionService]:
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return st, MarketIngestionService(st)


def _official_resolver(t0: datetime) -> FundingScheduleResolver:
    rec = FundingScheduleRecord(
        exchange="binance",
        symbol="BTCUSDT",
        interval_hours=8,
        effective_from=t0 - timedelta(days=30),
        effective_to=None,
        source="binance_fapi_fundingInfo",
        verified_at=t0 - timedelta(hours=1),
        schedule_version_id="sched_r2_v1",
    )
    return FundingScheduleResolver([rec])


def _ev(
    eid: str,
    rev_num: int,
    rate: str,
    *,
    st: datetime,
    symbol: str = "BTCUSDT",
    px: str | None = "10000",
    px_src: str | None = "mark_price",
    basis: str = "OBSERVED_LIVE",
) -> FundingSettlementEvent:
    return FundingSettlementEvent(
        exchange="binance",
        market_type="perp",
        symbol=symbol,
        contract_type="LINEAR_USDT_PERP",
        settlement_time=st,
        information_available_time=st + timedelta(seconds=5),
        rate_kind="SETTLED",
        settled_funding_rate=Decimal(rate),
        settlement_reference_price=Decimal(px) if px is not None else None,
        settlement_price_source=px_src,
        settlement_price_time=st if px_src is not None else None,
        funding_event_identity=eid,
        funding_revision_id=f"{eid}:v{rev_num}",
        funding_revision_num=rev_num,
        availability_basis=basis,
    )


def test_deriv_r2_01_confirmed_funding_requires_official_evidence() -> None:
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    base = {
        "source": "offline_fixture",
        "exchange": "binance",
        "market_type": "perp",
        "symbol": "BTCUSDT",
        "data_type": "funding_rate",
        "timeframe": "8h",
        "event_time": t0,
        "available_time": t0,
        "received_time": t0 + timedelta(seconds=5),
        "availability_basis": "OBSERVED_LIVE",
        "data_version": "v1",
        "is_final": True,
        "funding_rate": Decimal("0.0001"),
        "rate_kind": "SETTLED",
        "funding_interval_hours": 8,
        "funding_interval_status": "CONFIRMED",
    }
    with pytest.raises(DataContractError):
        validate_market_row("funding_rate", dict(base))
    with pytest.raises(DataContractError):
        validate_market_row(
            "funding_rate",
            {
                **base,
                "interval_evidence_id": "e1",
                "interval_evidence_type": "LOCAL_GUESS",
                "interval_source": "manual",
                "interval_verified_at": t0,
                "schedule_version_id": "sv1",
            },
        )
    ok = validate_market_row(
        "funding_rate",
        {
            **base,
            "interval_evidence_id": "e1",
            "interval_evidence_type": "EXCHANGE_OFFICIAL_SCHEDULE",
            "interval_source": "binance_fapi_fundingInfo",
            "interval_verified_at": t0,
            "schedule_version_id": "sv1",
        },
    )
    assert ok["funding_interval_status"] == "CONFIRMED"
    assert ok["interval_evidence_id"] == "e1"

    est_base = {**base, "funding_interval_status": "ESTIMATED"}
    with pytest.raises(DataContractError):
        validate_market_row("funding_rate", est_base)
    est_ok = validate_market_row("funding_rate", {**est_base, "interval_inference_method": "median_delta_v1"})
    assert est_ok["interval_inference_method"] == "median_delta_v1"


def test_deriv_r2_02_funding_schedule_resolver_as_of_visibility() -> None:
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    resolver = _official_resolver(t0)
    # Before verified_at -> UNKNOWN under strict as_of
    before = resolver.resolve_as_of(
        exchange="binance", symbol="BTCUSDT", settlement_time=t0, decision_time=t0 - timedelta(hours=2)
    )
    assert before.interval_status == "UNKNOWN"
    # At/after verified_at -> CONFIRMED
    after = resolver.resolve_as_of(
        exchange="binance", symbol="BTCUSDT", settlement_time=t0, decision_time=t0
    )
    assert after.interval_status == "CONFIRMED" and after.interval_hours == 8
    # Reconstruction ignores knowledge timestamp
    recon = resolver.resolve_for_reconstruction(exchange="binance", symbol="BTCUSDT", settlement_time=t0)
    assert recon.interval_status == "CONFIRMED" and recon.schedule_version_id == "sched_r2_v1"


def test_deriv_r2_03_funding_arrow_schema_preserves_evidence(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    ms = lambda d: int(d.timestamp() * 1000)
    resolver = _official_resolver(t0)

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/fapi/v1/premiumIndex":
            return httpx.Response(
                200,
                json={
                    "symbol": "BTCUSDT",
                    "markPrice": "90100.0",
                    "indexPrice": "90000.0",
                    "lastFundingRate": "0.00015",
                    "nextFundingTime": ms(t0 + timedelta(hours=8)),
                    "time": ms(t0),
                },
            )
        return httpx.Response(404)

    ad = BinancePublicAdapter(
        transport=httpx.MockTransport(handler),
        clock_fn=lambda: t0 + timedelta(seconds=5),
    )
    bundle = ad.fetch_premium_index_bundle(symbol="BTCUSDT", schedule_resolver=resolver)
    fr = bundle["funding_snapshot"]
    for col in (
        "interval_evidence_id",
        "interval_evidence_type",
        "interval_source",
        "interval_verified_at",
        "schedule_version_id",
        "interval_inference_method",
    ):
        assert col in ARROW_SCHEMAS["funding_rate"].names
    st, ing = _setup(tmp_path, "r2_03")
    resolver.persist_to_index_store(st.index_store)
    ing.ingest_records(
        exchange="binance",
        market_type="perp",
        symbol="BTCUSDT",
        data_type="funding_rate",
        timeframe=fr["timeframe"],
        records=[fr],
    )
    got = st.query_point_in_time(
        exchange="binance",
        market_type="perp",
        symbol="BTCUSDT",
        data_type="funding_rate",
        timeframe=fr["timeframe"],
        decision_time=t0 + timedelta(seconds=10),
        actor_role=ActorRole.STRATEGIST_AGENT,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
    )
    assert len(got) == 1
    assert got[0]["interval_evidence_id"] == fr["interval_evidence_id"]
    assert got[0]["schedule_version_id"] == "sched_r2_v1"


def test_deriv_r2_04_funding_settlement_event_factory_recomputes_id() -> None:
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    rec = {
        "exchange": "binance",
        "market_type": "perp",
        "symbol": "BTCUSDT",
        "funding_time": t0,
        "available_time": t0,
        "received_time": t0 + timedelta(seconds=5),
        "rate_kind": "SETTLED",
        "funding_rate": Decimal("0.0001"),
        "availability_basis": "OBSERVED_LIVE",
        "data_version": "v2",
        "funding_event_identity": "SPOOFED_CALLER_ID",
    }
    ev = FundingSettlementEventFactory.from_settled_record(
        rec,
        settlement_reference_price="90000",
        settlement_price_source="mark_price",
        settlement_price_time=t0,
    )
    assert ev.funding_event_identity != "SPOOFED_CALLER_ID"
    assert ev.funding_revision_num == 2

    with pytest.raises(DataContractError):
        FundingSettlementEventFactory.from_settled_record({**rec, "rate_kind": "INDICATIVE"})


def test_deriv_r2_05_legacy_funding_signature_equivalence() -> None:
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    full_row = validate_market_row(
        "funding_rate",
        {
            "source": "offline_fixture",
            "exchange": "binance",
            "market_type": "perp",
            "symbol": "BTCUSDT",
            "data_type": "funding_rate",
            "timeframe": "8h",
            "event_time": t0,
            "available_time": t0,
            "received_time": t0 + timedelta(seconds=5),
            "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1",
            "is_final": True,
            "funding_rate": Decimal("0.0001"),
            "rate_kind": "SETTLED",
            "funding_interval_hours": 8,
            "funding_interval_status": "CONFIRMED",
            "interval_evidence_id": "e1",
            "interval_evidence_type": "EXCHANGE_OFFICIAL_SCHEDULE",
            "interval_source": "binance_fapi_fundingInfo",
            "interval_verified_at": t0,
            "schedule_version_id": "sv1",
        },
    )
    sig7 = compute_business_signature("funding_rate", full_row)
    legacy_sig = tuple(sig7[:3])
    assert is_legacy_funding_signature(legacy_sig) is True
    assert is_legacy_funding_signature(sig7) is False
    assert funding_signatures_equivalent(legacy_sig, sig7) is True
    diff_legacy = ("0.00020000", sig7[1], sig7[2])
    assert funding_signatures_equivalent(diff_legacy, sig7) is False


def test_deriv_r2_06_cashflow_calculation_mode_allowlist() -> None:
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    calc = FundingCashflowCalculator()
    pos = FundingPositionSnapshot("p1", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
    unv_ev = _ev("eu", 1, "0.0001", st=t0, basis="UNVERIFIED_FINAL_ONLY")

    r_obs = calc.calculate_single(event=unv_ev, position=pos, calculation_mode="OBSERVED_SETTLEMENT")
    assert r_obs.calculation_status == FundingCostEligibility.INELIGIBLE_SOURCE

    r_post = calc.calculate_single(event=unv_ev, position=pos, calculation_mode="POST_HOC_RECONSTRUCTION")
    assert r_post.calculation_status == FundingCostEligibility.COMPUTABLE
    assert r_post.funding_cashflow == Decimal("-1")

    with pytest.raises(DataContractError):
        calc.calculate_single(event=unv_ev, position=pos, calculation_mode="INVALID_MODE")


def test_deriv_r2_07_cashflow_untrusted_reference_price_source() -> None:
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    calc = FundingCashflowCalculator()
    pos = FundingPositionSnapshot("p1", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
    ev = _ev("eu_src", 1, "0.0001", st=t0, px_src="arbitrary_spot_guess")
    res = calc.calculate_single(event=ev, position=pos)
    assert res.calculation_status == FundingCostEligibility.UNTRUSTED_REFERENCE_PRICE_SOURCE


def test_deriv_r2_08_cashflow_exact_boundary_defaults_ambiguous() -> None:
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    calc = FundingCashflowCalculator()
    ev = _ev("eb", 1, "0.0001", st=t0)
    pos_unverified = FundingPositionSnapshot("pb1", t0, Decimal("1"), "LONG", boundary_order_verified=False, exchange="binance", market_type="perp", symbol="BTCUSDT")
    assert calc.calculate_single(event=ev, position=pos_unverified).calculation_status == FundingCostEligibility.AMBIGUOUS

    pos_verified = FundingPositionSnapshot("pb2", t0, Decimal("1"), "LONG", boundary_order_verified=True, exchange="binance", market_type="perp", symbol="BTCUSDT")
    res_ok = calc.calculate_single(event=ev, position=pos_verified)
    assert res_ok.calculation_status == FundingCostEligibility.COMPUTABLE
    assert res_ok.funding_cashflow == Decimal("-1")


def test_deriv_r2_09_cashflow_composite_context_isolation() -> None:
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    calc = FundingCashflowCalculator()
    ev = _ev("ec", 1, "0.0001", st=t0, basis="OBSERVED_LIVE")
    pos = FundingPositionSnapshot("p1", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")

    _, d_a = calc.apply_or_adjust(event=ev, position=pos, calculation_mode="OBSERVED_SETTLEMENT", context_id="acct_a")
    _, d_b = calc.apply_or_adjust(event=ev, position=pos, calculation_mode="OBSERVED_SETTLEMENT", context_id="acct_b")
    assert d_a == Decimal("-1") and d_b == Decimal("-1")
    assert calc.total_applied_cashflow(context_id="acct_a") == Decimal("-1")
    assert calc.total_applied_cashflow(context_id="acct_b") == Decimal("-1")
    assert calc.total_applied_cashflow() == Decimal("-2")


def test_deriv_r2_10_cashflow_series_instrument_isolation_and_conflict() -> None:
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    calc = FundingCashflowCalculator()
    ev_eth = _ev("e_eth", 1, "0.0001", st=t0, symbol="ETHUSDT")
    btc_pos = FundingPositionSnapshot("p_btc", t0 - timedelta(minutes=1), Decimal("2"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
    out = calc.calculate_series(events=[ev_eth], position_snapshots=[btc_pos], opening_position_flat=False)
    assert out[0][0].calculation_status == FundingCostEligibility.MISSING_POSITION_EVIDENCE

    eth_a = FundingPositionSnapshot("pe1", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="ETHUSDT")
    eth_b = FundingPositionSnapshot("pe2", t0 - timedelta(minutes=1), Decimal("2"), "LONG", exchange="binance", market_type="perp", symbol="ETHUSDT")
    with pytest.raises(DataConflictError):
        calc.calculate_series(events=[ev_eth], position_snapshots=[eth_a, eth_b])


def test_deriv_r2_11_reference_klines_full_ohlc_and_conservative_final() -> None:
    t_open = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t_close = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    ms = lambda d: int(d.timestamp() * 1000)

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/fapi/v1/time":
            return httpx.Response(200, json={"serverTime": ms(t_close + timedelta(seconds=5))})
        if req.url.path == "/fapi/v1/markPriceKlines":
            return httpx.Response(
                200,
                json=[[ms(t_open), "90000", "90500", "89800", "90200", "0", ms(t_close) - 1]],
            )
        return httpx.Response(404)

    # Request started BEFORE close -> conservatively NOT final
    ad_early = BinancePublicAdapter(
        transport=httpx.MockTransport(handler),
        clock_fn=lambda: t_close - timedelta(seconds=1),
    )
    bars_early = ad_early.fetch_mark_price_klines(symbol="BTCUSDT", timeframe="1h")
    assert bars_early[0]["is_final"] is False
    assert Decimal(str(bars_early[0]["open"])) == Decimal("90000")
    assert Decimal(str(bars_early[0]["high"])) == Decimal("90500")
    assert Decimal(str(bars_early[0]["low"])) == Decimal("89800")
    assert Decimal(str(bars_early[0]["close"])) == Decimal("90200")

    # Request started AT/AFTER close -> final
    ad_ok = BinancePublicAdapter(
        transport=httpx.MockTransport(handler),
        clock_fn=lambda: t_close + timedelta(seconds=5),
    )
    bars_ok = ad_ok.fetch_mark_price_klines(symbol="BTCUSDT", timeframe="1h")
    assert bars_ok[0]["is_final"] is True


def test_deriv_r2_12_oi_strict_pit_and_numeric_version_sort() -> None:
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    r_v2 = OpenInterestRecord(
        source="binance_fapi", exchange="binance", symbol="BTCUSDT", period="5m",
        observed_time=t0, event_time=t0, available_time=t0, received_time=t0 + timedelta(seconds=1),
        availability_basis="OBSERVED_LIVE", open_interest="100", open_interest_unit="BASE", data_version="v2",
    )
    r_v10 = OpenInterestRecord(
        source="binance_fapi", exchange="binance", symbol="BTCUSDT", period="5m",
        observed_time=t0, event_time=t0, available_time=t0, received_time=t0 + timedelta(seconds=2),
        availability_basis="OBSERVED_LIVE", open_interest="200", open_interest_unit="BASE", data_version="v10",
    )

    picked = resample_oi_state(
        [r_v2, r_v10],
        bucket_start=t0,
        bucket_end=t0 + timedelta(minutes=5),
        decision_time=t0 + timedelta(seconds=5),
        query_mode="OBSERVED_AS_OF",
    )
    assert picked is not None and Decimal(picked.open_interest) == Decimal("200")

    with pytest.raises(DataContractError):
        resample_oi_state(
            [r_v2],
            bucket_start=t0,
            bucket_end=t0 + timedelta(minutes=5),
            decision_time=t0.replace(tzinfo=None),
        )

    r_unv = OpenInterestRecord(
        source="binance_fapi", exchange="binance", symbol="BTCUSDT", period="5m",
        observed_time=t0, event_time=t0, available_time=t0, received_time=t0 + timedelta(seconds=3),
        availability_basis="UNVERIFIED_FINAL_ONLY", open_interest="300", open_interest_unit="BASE", data_version="v11",
    )
    with pytest.raises(ValueError):
        resample_oi_state(
            [r_v2, r_unv],
            bucket_start=t0,
            bucket_end=t0 + timedelta(minutes=5),
            decision_time=t0 + timedelta(seconds=5),
            query_mode="OBSERVED_AS_OF",
        )


def test_deriv_r2_13_oi_value_currency_and_period_contract() -> None:
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    base = {
        "source": "binance_fapi",
        "exchange": "binance",
        "market_type": "perp",
        "symbol": "BTCUSDT",
        "data_type": "open_interest",
        "timeframe": "5m",
        "period": "5m",
        "event_time": t0,
        "available_time": t0,
        "received_time": t0 + timedelta(seconds=5),
        "availability_basis": "OBSERVED_LIVE",
        "data_version": "v1",
        "is_final": True,
        "open_interest": Decimal("1234.5"),
        "open_interest_value": Decimal("111111.0"),
        "open_interest_unit": "BASE",
    }
    with pytest.raises(DataContractError):
        validate_market_row("open_interest", dict(base))
    with pytest.raises(DataContractError):
        validate_market_row("open_interest", {**base, "value_currency": "USDT", "period": "15m"})
    ok = validate_market_row("open_interest", {**base, "value_currency": "USDT"})
    assert ok["value_currency"] == "USDT"


def test_deriv_r2_14_derivatives_backfill_service_and_subprocess_recovery(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=8)
    ms = lambda d: int(d.timestamp() * 1000)

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/fapi/v1/fundingRate":
            return httpx.Response(
                200,
                json=[
                    {"symbol": "BTCUSDT", "fundingRate": "0.0001", "fundingTime": ms(t0)},
                    {"symbol": "BTCUSDT", "fundingRate": "0.0002", "fundingTime": ms(t1)},
                ],
            )
        return httpx.Response(404)

    db_path = tmp_path / "bf.duckdb"
    pq_root = tmp_path / "pq_bf"
    cp_path = tmp_path / "cp.sqlite"
    st, ing = _setup(tmp_path, "bf_stub")
    # Use explicit paths for subprocess recovery
    st = DuckDBParquetStore(db_path, pq_root)
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    cp = BackfillCheckpointStore(cp_path)
    ad = BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: t1 + timedelta(hours=1))
    svc = DerivativesBackfillService(adapter=ad, ingestion=ing, checkpoint_store=cp)

    job = svc.run_funding_backfill(
        symbol="BTCUSDT",
        start_time=t0,
        end_time=t1 + timedelta(minutes=1),
        page_limit=10,
    )
    assert job["status"] == "COMPLETED"
    assert job["rows_written"] == 2

    # Fresh Python subprocess resuming completed job must remain idempotent
    code = f"""
from pathlib import Path
from datetime import datetime, timezone
import httpx
from data.storage.duckdb_store import DuckDBParquetStore
from data.collectors.ingestion import MarketIngestionService
from data.collectors.binance import BinancePublicAdapter
from data.historical.downloader import BackfillCheckpointStore
from data.derivatives import DerivativesBackfillService

st = DuckDBParquetStore(Path({str(db_path)!r}), Path({str(pq_root)!r}))
ing = MarketIngestionService(st)
cp = BackfillCheckpointStore(Path({str(cp_path)!r}))
ad = BinancePublicAdapter(transport=httpx.MockTransport(lambda req: httpx.Response(500)))
svc = DerivativesBackfillService(adapter=ad, ingestion=ing, checkpoint_store=cp)
res = svc.run_funding_backfill(
    symbol="BTCUSDT",
    start_time=datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc),
    end_time=datetime(2026, 12, 1, 8, 1, tzinfo=timezone.utc),
    page_limit=10,
    job_id={job["job_id"]!r},
)
assert res["status"] == "COMPLETED"
assert res["rows_written"] == 2
"""
    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr


def test_deriv_r2_15_rate_limiter_418_ip_global_cooldown() -> None:
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    until = t0 + timedelta(seconds=120)
    lim = SharedWeightRateLimiter()
    lim.set_cooldown(until, scope="fapi:BTCUSDT", ip_global=True)
    assert lim.get_cooldown("spot:ETHUSDT") == until
    assert lim.get_cooldown("fapi:ETHUSDT") == until


def test_deriv_r2_16_funding_event_factory_rejects_naive_and_missing_rate() -> None:
    t0 = datetime(2026, 12, 1, 8, 0)  # naive
    with pytest.raises(DataContractError):
        FundingSettlementEventFactory.from_settled_record(
            {
                "exchange": "binance",
                "market_type": "perp",
                "symbol": "BTCUSDT",
                "funding_time": t0,
                "available_time": t0,
                "rate_kind": "SETTLED",
                "funding_rate": Decimal("0.0001"),
            }
        )
    with pytest.raises(DataContractError):
        FundingSettlementEventFactory.from_settled_record(
            {
                "exchange": "binance",
                "market_type": "perp",
                "symbol": "BTCUSDT",
                "available_time": datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc),
                "rate_kind": "SETTLED",
                "funding_rate": Decimal("0.0001"),
            }
        )
