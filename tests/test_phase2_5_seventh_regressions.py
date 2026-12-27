"""PHASE 2.5 第七轮独立审查（R7）前置失败回归测试（两大最终阻断项）。"""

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
from data.contracts import DataConflictError
from data.derivatives import (
    FundingCashflowCalculator,
    FundingPositionSnapshot,
    FundingScheduleRecord,
    FundingScheduleResolver,
    FundingSettlementEvent,
)
from data.storage.duckdb_store import DuckDBParquetStore
from data.storage.index_store import compute_market_event_key


def _setup(tmp_path: Path, name: str) -> tuple[DuckDBParquetStore, MarketIngestionService]:
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return st, MarketIngestionService(st)


def test_r7_fail_01_batch_proof_link_failure_must_rollback_formal_batch(tmp_path: Path) -> None:
    """FINAL-P0-02: 正式批次包含 2 条 CONFIRMED Funding，写第 2 条 proof link 失败时整批必须回滚，不得出现半提交。"""
    st, ing = _setup(tmp_path, "r7_f01")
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

    # Inject real SQLite failure via trigger on the 2nd proof link row inside the real transaction
    con = sqlite3.connect(str(st.index_store.index_db_path))
    try:
        con.execute(
            """
            CREATE TRIGGER fail_second_proof_link
            BEFORE INSERT ON funding_event_proof_links
            WHEN (SELECT COUNT(*) FROM funding_event_proof_links) >= 1
            BEGIN
                SELECT RAISE(ABORT, 'INJECTED_PROOF_LINK_TX_FAIL');
            END;
            """
        )
        con.commit()
    finally:
        con.close()

    with pytest.raises(Exception):
        ing.ingest_records(
            exchange="binance", market_type="perp", symbol="BTCUSDT",
            data_type="funding_rate", timeframe="8h", records=[r0, r1],
        )

    # Reopen fresh store: MUST NOT have committed formal batch or partial proof link!
    st2 = DuckDBParquetStore(tmp_path / "r7_f01.duckdb", tmp_path / "pq_r7_f01")
    mk0 = compute_market_event_key(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h", event_time=t0, subtype="SETTLED")
    mk1 = compute_market_event_key(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h", event_time=t1, subtype="SETTLED")
    assert st2.index_store.list_funding_event_proofs(mk0) == []
    assert st2.index_store.list_funding_event_proofs(mk1) == []


def test_r7_fail_02_obs_upgrade_proof_failure_must_rollback_observation(tmp_path: Path) -> None:
    """FINAL-P0-02: 仅观察/证明升级路径写入证明 B 时失败，不得提前提交新 Observation 证据。"""
    st, ing = _setup(tmp_path, "r7_f02")
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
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

    con = sqlite3.connect(str(st.index_store.index_db_path))
    try:
        before_obs = con.execute("SELECT COUNT(*) FROM observation_index").fetchone()[0]
        con.execute(
            """
            CREATE TRIGGER fail_proof_b
            BEFORE INSERT ON funding_event_proof_links
            BEGIN
                SELECT RAISE(ABORT, 'INJECTED_PROOF_B_FAIL');
            END;
            """
        )
        con.commit()
    finally:
        con.close()

    with pytest.raises(Exception):
        ing.ingest_records(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h", records=[{
            **base, "available_time": t0 + timedelta(seconds=10), "received_time": t0 + timedelta(seconds=20),
            "interval_evidence_id": ev_b.interval_evidence_id, "interval_verified_at": t0 + timedelta(seconds=10), "schedule_version_id": "sv_b",
        }])

    con = sqlite3.connect(str(st.index_store.index_db_path))
    try:
        after_obs = con.execute("SELECT COUNT(*) FROM observation_index").fetchone()[0]
    finally:
        con.close()
    assert after_obs == before_obs


def test_r7_fail_03_cross_physical_chain_local_version_must_not_hide_diff_rate() -> None:
    """FINAL-P0-03-A: unknown/v2 (0.00020) 与 8h/v1 (0.00025) 跨物理链不同经济内容缺少权威顺序时不得静默忽略。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    calc = FundingCashflowCalculator()
    pos = FundingPositionSnapshot("p1", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
    ev_u2 = FundingSettlementEvent(
        "binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=10),
        "SETTLED", Decimal("0.00020"), Decimal("10000"), "mark_price", t0,
        "e_u", "unknown:v2", "OBSERVED_LIVE", 2, "UNKNOWN",
    )
    ev_8h1 = FundingSettlementEvent(
        "binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=20),
        "SETTLED", Decimal("0.00025"), Decimal("10000"), "mark_price", t0,
        "e_8", "8h:v1", "OBSERVED_LIVE", 1, "CONFIRMED",
    )
    calc.apply_or_adjust(event=ev_u2, position=pos)
    with pytest.raises(DataConflictError):
        calc.apply_or_adjust(event=ev_8h1, position=pos)
