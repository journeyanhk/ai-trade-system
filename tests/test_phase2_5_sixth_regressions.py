"""PHASE 2.5 第六轮独立增量审查（R6）真实前置失败回归测试。"""

from __future__ import annotations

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
from data.collectors.rate_limiter import get_shared_rate_limiter, reset_shared_rate_limiters_for_test
from data.contracts import DataConflictError, DataContractError
from data.derivatives import (
    DerivativesBackfillService,
    FundingCashflowCalculator,
    FundingPositionSnapshot,
    FundingScheduleRecord,
    FundingScheduleResolver,
    FundingSettlementEvent,
    OpeningFlatProof,
)
from data.historical.downloader import BackfillCheckpointStore
from data.storage.duckdb_store import DuckDBParquetStore
from data.storage.index_store import compute_market_event_key


def _setup(tmp_path: Path, name: str) -> tuple[DuckDBParquetStore, MarketIngestionService]:
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return st, MarketIngestionService(st)


def test_r6_fail_01_batch_failure_must_not_commit_first_proof_link(tmp_path: Path) -> None:
    """FINAL-P0-02-A/E: 同批第一条证明合法、第二条证明不存在，整批失败后不得残留第一条 proof link。"""
    st, ing = _setup(tmp_path, "r6_f01")
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=8)
    rec_a = FundingScheduleRecord("binance", "BTCUSDT", 8, t0 - timedelta(days=10), None, "binance_fapi_fundingInfo", t0, "sv_ok")
    res_a = FundingScheduleResolver([rec_a])
    res_a.persist_to_index_store(st.index_store)
    ev_a = res_a.resolve_as_of(exchange="binance", symbol="BTCUSDT", settlement_time=t0, decision_time=t0)

    good = {
        "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "funding_rate", "timeframe": "8h", "event_time": t0, "available_time": t0,
        "received_time": t0 + timedelta(seconds=5), "availability_basis": "OBSERVED_LIVE",
        "data_version": "v1", "is_final": True, "funding_rate": Decimal("0.0001"), "rate_kind": "SETTLED",
        "funding_interval_hours": 8, "funding_interval_status": "CONFIRMED",
        "interval_evidence_id": ev_a.interval_evidence_id,
        "interval_evidence_type": "EXCHANGE_OFFICIAL_SCHEDULE",
        "interval_source": "binance_fapi_fundingInfo", "interval_verified_at": t0, "schedule_version_id": "sv_ok",
    }
    bad = {
        **good, "event_time": t1, "available_time": t1, "received_time": t1 + timedelta(seconds=5),
        "interval_evidence_id": "nonexistent_proof_id",
    }
    with pytest.raises(DataContractError):
        ing.ingest_records(
            exchange="binance", market_type="perp", symbol="BTCUSDT",
            data_type="funding_rate", timeframe="8h", records=[good, bad],
        )
    mk_good = compute_market_event_key(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="funding_rate", timeframe="8h", event_time=t0, subtype="SETTLED",
    )
    assert st.index_store.list_funding_event_proofs(mk_good) == []


def test_r6_fail_02_obs_conflict_must_not_commit_new_proof_link(tmp_path: Path) -> None:
    """FINAL-P0-02-E: 已有事件 A+证明 A，新输入证明 B 合法但同接收时间业务冲突，失败后不得残留证明 B 关联。"""
    st, ing = _setup(tmp_path, "r6_f02")
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    rec_a = FundingScheduleRecord("binance", "BTCUSDT", 8, t0 - timedelta(days=10), None, "binance_fapi_fundingInfo", t0, "sv_a")
    rec_b = FundingScheduleRecord("binance", "BTCUSDT", 8, t0 - timedelta(days=10), None, "binance_fapi_fundingInfo", t0, "sv_b")
    res_a, res_b = FundingScheduleResolver([rec_a]), FundingScheduleResolver([rec_b])
    res_a.persist_to_index_store(st.index_store)
    res_b.persist_to_index_store(st.index_store)
    ev_a = res_a.resolve_as_of(exchange="binance", symbol="BTCUSDT", settlement_time=t0, decision_time=t0)
    ev_b = res_b.resolve_as_of(exchange="binance", symbol="BTCUSDT", settlement_time=t0, decision_time=t0)

    base = {
        "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "funding_rate", "timeframe": "8h", "event_time": t0, "available_time": t0,
        "received_time": t0 + timedelta(seconds=5), "availability_basis": "OBSERVED_LIVE",
        "data_version": "v1", "is_final": True, "rate_kind": "SETTLED",
        "funding_interval_hours": 8, "funding_interval_status": "CONFIRMED",
        "interval_evidence_type": "EXCHANGE_OFFICIAL_SCHEDULE",
        "interval_source": "binance_fapi_fundingInfo", "interval_verified_at": t0,
    }
    ing.ingest_records(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h", records=[{
        **base, "funding_rate": Decimal("0.0001"), "interval_evidence_id": ev_a.interval_evidence_id, "schedule_version_id": "sv_a",
    }])
    # Same received_time, different funding_rate -> DataConflictError
    with pytest.raises(DataConflictError):
        ing.ingest_records(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h", records=[{
            **base, "funding_rate": Decimal("0.0009"), "interval_evidence_id": ev_b.interval_evidence_id, "schedule_version_id": "sv_b",
        }])
    mk = compute_market_event_key(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="funding_rate", timeframe="8h", event_time=t0, subtype="SETTLED",
    )
    linked_ids = {r["interval_evidence_id"] for r in st.index_store.list_funding_event_proofs(mk)}
    assert linked_ids == {ev_a.interval_evidence_id}


def test_r6_fail_03_mixed_out_of_range_full_page_must_not_complete(tmp_path: Path) -> None:
    """FINAL-P0-04: effective_limit=2 混合越界满页（1 条旧记录 + 1 条有效新记录）不得假短页提前 COMPLETED。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=8)
    t2 = t1 + timedelta(hours=8)
    ms = lambda d: int(d.timestamp() * 1000)

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/fapi/v1/fundingRate":
            # Full page of 2: 1 row strictly BEFORE start_time (out of range) + 1 valid row
            return httpx.Response(
                200,
                json=[
                    {"symbol": "BTCUSDT", "fundingRate": "0.0001", "fundingTime": ms(t0 - timedelta(hours=8))},
                    {"symbol": "BTCUSDT", "fundingRate": "0.0002", "fundingTime": ms(t0)},
                ],
            )
        return httpx.Response(404)

    st, ing = _setup(tmp_path, "r6_f03")
    cp = BackfillCheckpointStore(tmp_path / "cp.sqlite")
    ad = BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: t2 + timedelta(hours=1))
    svc = DerivativesBackfillService(adapter=ad, ingestion=ing, checkpoint_store=cp)
    with pytest.raises(DataContractError):
        svc.run_funding_backfill(symbol="BTCUSDT", start_time=t0, end_time=t2, page_limit=2)


def test_r6_fail_04_calculate_single_returns_canonical_event_id() -> None:
    """FINAL-P0-03-A: calculate_single() 返回的 funding_event_id 必须为规范化经济事件身份。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    calc = FundingCashflowCalculator()
    pos = FundingPositionSnapshot("p1", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
    ev_a = FundingSettlementEvent("binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=5), "SETTLED", Decimal("0.0001"), Decimal("10000"), "mark_price", t0, "SPOOF_A", "v1", "OBSERVED_LIVE", 1)
    ev_b = FundingSettlementEvent("binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=5), "SETTLED", Decimal("0.0001"), Decimal("10000"), "mark_price", t0, "SPOOF_B", "v1", "OBSERVED_LIVE", 1)
    r_a = calc.calculate_single(event=ev_a, position=pos)
    r_b = calc.calculate_single(event=ev_b, position=pos)
    assert r_a.funding_event_id == r_b.funding_event_id
    assert r_a.funding_event_id != "SPOOF_A"


def test_r6_fail_05_opening_flat_proof_requires_effective_to() -> None:
    """FINAL-P0-03-E: OpeningFlatProof 不得允许 effective_to=None 无限覆盖未来。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    with pytest.raises(DataContractError):
        OpeningFlatProof("pf_inf", "binance", "perp", "BTCUSDT", t0, "genesis", effective_to=None)


def test_r6_fail_06_default_shared_rate_limiter_enables_request_budget() -> None:
    """FINAL-P1-01-A: get_shared_rate_limiter() 默认必须启用 max_requests_per_minute 请求次数预算。"""
    reset_shared_rate_limiters_for_test()
    lim = get_shared_rate_limiter("binance")
    assert lim.max_requests_per_minute is not None and lim.max_requests_per_minute > 0
