"""PHASE 2.5 第七轮独立审查（R7）两大阻断项完整验收测试。"""

from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole
from data.collectors.base import initialize_trusted_data_store
from data.collectors.ingestion import MarketIngestionService
from data.contracts import DataConflictError, DataContractError
from data.derivatives import (
    FundingCashflowCalculator,
    FundingPositionSnapshot,
    FundingScheduleRecord,
    FundingScheduleResolver,
    FundingSettlementEvent,
    SettlementPriceEvidence,
)
from data.storage.duckdb_store import DuckDBParquetStore
from data.storage.index_store import compute_market_event_key


def _setup(tmp_path: Path, name: str) -> tuple[DuckDBParquetStore, MarketIngestionService]:
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return st, MarketIngestionService(st)


def test_r7_acc_01_atomic_proof_batch_recovery_and_idempotency(tmp_path: Path) -> None:
    """FINAL-P0-02: 触发器回滚后移除故障重放，全部正式记录与证明关联原子落盘且重放幂等。"""
    st, ing = _setup(tmp_path, "r7_a01")
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=8)
    rec = FundingScheduleRecord("binance", "BTCUSDT", 8, t0 - timedelta(days=10), None, "binance_fapi_fundingInfo", t0, "sv_ok")
    res = FundingScheduleResolver([rec])
    res.persist_to_index_store(st.index_store)
    ev = res.resolve_as_of(exchange="binance", symbol="BTCUSDT", settlement_time=t0, decision_time=t0)

    r0 = {
        "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "funding_rate", "timeframe": "8h", "event_time": t0, "available_time": t0,
        "received_time": t0 + timedelta(seconds=5), "availability_basis": "OBSERVED_LIVE",
        "data_version": "v1", "is_final": True, "funding_rate": Decimal("0.0001"), "rate_kind": "SETTLED",
        "funding_interval_hours": 8, "funding_interval_status": "CONFIRMED",
        "interval_evidence_id": ev.interval_evidence_id,
        "interval_evidence_type": "EXCHANGE_OFFICIAL_SCHEDULE",
        "interval_source": "binance_fapi_fundingInfo", "interval_verified_at": t0, "schedule_version_id": "sv_ok",
    }
    r1 = {**r0, "event_time": t1, "available_time": t1, "received_time": t1 + timedelta(seconds=5)}

    con = sqlite3.connect(str(st.index_store.index_db_path))
    try:
        con.execute("CREATE TRIGGER fail_2nd BEFORE INSERT ON funding_event_proof_links WHEN (SELECT COUNT(*) FROM funding_event_proof_links) >= 1 BEGIN SELECT RAISE(ABORT, 'FAIL_2ND'); END;")
        con.commit()
    finally:
        con.close()

    with pytest.raises(Exception):
        ing.ingest_records(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h", records=[r0, r1])

    con = sqlite3.connect(str(st.index_store.index_db_path))
    try:
        con.execute("DROP TRIGGER fail_2nd")
        con.commit()
    finally:
        con.close()

    ing.ingest_records(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h", records=[r0, r1])
    # Idempotent replay
    ing.ingest_records(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h", records=[r0, r1])

    mk0 = compute_market_event_key(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h", event_time=t0, subtype="SETTLED")
    mk1 = compute_market_event_key(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h", event_time=t1, subtype="SETTLED")
    assert len(st.index_store.list_funding_event_proofs(mk0)) == 1
    assert len(st.index_store.list_funding_event_proofs(mk1)) == 1


def test_r7_acc_02_cross_chain_authoritative_economic_revision_delta() -> None:
    """FINAL-P0-03-A: 具备权威 economic_revision_num 时 unknown/v2 (0.00020) -> 8h/v1 (0.00025) 差额 -0.50。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    calc = FundingCashflowCalculator()
    pos = FundingPositionSnapshot("p1", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
    ev_u2 = FundingSettlementEvent(
        "binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=10),
        "SETTLED", Decimal("0.00020"), Decimal("10000"), "mark_price", t0,
        "e_u", "unknown:v2", "OBSERVED_LIVE", 2, "UNKNOWN",
        economic_revision_num=2,
    )
    ev_8h1 = FundingSettlementEvent(
        "binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=20),
        "SETTLED", Decimal("0.00025"), Decimal("10000"), "mark_price", t0,
        "e_8", "8h:v1", "OBSERVED_LIVE", 1, "CONFIRMED",
        economic_revision_num=3,
    )
    r1, d1 = calc.apply_or_adjust(event=ev_u2, position=pos)
    r2, d2 = calc.apply_or_adjust(event=ev_8h1, position=pos)
    assert r1.funding_cashflow == Decimal("-2.00") and d1 == Decimal("-2.00")
    assert r2.funding_cashflow == Decimal("-2.50") and d2 == Decimal("-0.50")
    # Out-of-order replay of older economic_revision_num=2 MUST NOT revert
    r3, d3 = calc.apply_or_adjust(event=ev_u2, position=pos)
    assert r3.funding_cashflow == Decimal("-2.50") and d3 == Decimal("0")


def test_r7_acc_03_settlement_price_evidence_and_independent_price_revision() -> None:
    """FINAL-P0-03-B/C: 正式 Mark 价格证据转换、独立价格修订 10000->10100 (delta=-0.01)、防外部篡改与防回退。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    px_v1 = SettlementPriceEvidence.from_mark_price_record({
        "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "mark_price", "is_final": True,
        "mark_price": Decimal("10000"), "close_time": t0, "available_time": t0 + timedelta(seconds=2),
        "data_version": "v1", "revision_id": "mark:v1",
    })
    px_v2 = SettlementPriceEvidence.from_mark_price_record({
        "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "mark_price", "is_final": True,
        "mark_price": Decimal("10100"), "close_time": t0, "available_time": t0 + timedelta(seconds=10),
        "data_version": "v2", "revision_id": "mark:v2",
    })
    # External price override against bound SettlementPriceEvidence MUST fail
    with pytest.raises(DataContractError):
        FundingSettlementEvent(
            "binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=5),
            "SETTLED", Decimal("0.0001"), Decimal("99999"), "mark_price", t0,
            "e1", "8h:v1", "OBSERVED_LIVE", 1, price_evidence=px_v1,
        )

    calc = FundingCashflowCalculator()
    pos = FundingPositionSnapshot("p1", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
    ev1 = FundingSettlementEvent(
        "binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=5),
        "SETTLED", Decimal("0.0001"), None, None, None,
        "e1", "8h:v1", "OBSERVED_LIVE", 1, price_evidence=px_v1,
    )
    ev2 = FundingSettlementEvent(
        "binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=15),
        "SETTLED", Decimal("0.0001"), None, None, None,
        "e1", "8h:v1", "OBSERVED_LIVE", 1, price_evidence=px_v2,
    )
    r1, d1 = calc.apply_or_adjust(event=ev1, position=pos)
    r2, d2 = calc.apply_or_adjust(event=ev2, position=pos)
    assert r1.funding_cashflow == Decimal("-1.00") and d1 == Decimal("-1.00")
    assert r2.funding_cashflow == Decimal("-1.01") and d2 == Decimal("-0.01")
    assert r1.price_evidence_id == px_v1.price_evidence_id
    assert r2.price_evidence_id == px_v2.price_evidence_id
    # Old price evidence replay MUST NOT revert
    r_old, d_old = calc.apply_or_adjust(event=ev1, position=pos)
    assert r_old.funding_cashflow == Decimal("-1.01") and d_old == Decimal("0")

    # Same price_revision_num=2 with conflicting price value MUST raise DataConflictError
    px_v2_conflict = SettlementPriceEvidence.from_mark_price_record({
        "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "mark_price", "is_final": True,
        "mark_price": Decimal("10200"), "close_time": t0, "available_time": t0 + timedelta(seconds=20),
        "data_version": "v2", "revision_id": "mark:v2_alt",
    })
    ev2_bad = FundingSettlementEvent(
        "binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=25),
        "SETTLED", Decimal("0.0001"), None, None, None,
        "e1", "8h:v1", "OBSERVED_LIVE", 1, price_evidence=px_v2_conflict,
    )
    with pytest.raises(DataConflictError):
        calc.apply_or_adjust(event=ev2_bad, position=pos)
