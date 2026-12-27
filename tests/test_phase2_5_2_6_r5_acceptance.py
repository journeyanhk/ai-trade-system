"""PHASE 2.5 / PHASE 2.6 R5 正式端到端集成与验收测试。"""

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
from data.derivatives import FundingCashflowCalculator, FundingPositionSnapshot
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode
from data.validation import (
    AnomalyType,
    DataQualityMonitor,
    DataQualityStatus,
    DataQualityStore,
)


def _setup(tmp_path: Path, name: str) -> tuple[DuckDBParquetStore, MarketIngestionService]:
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return st, MarketIngestionService(st)


def test_r5_acc_01_formal_spread_e2e_ingestion_to_quality_store_reopen(tmp_path: Path) -> None:
    """R5 P26-P1-01: SpreadSnapshotRecord -> Ingestion -> SQLite/Parquet -> PIT -> evaluate_realtime_spread_from_store -> 重开。"""
    st, ing = _setup(tmp_path, "r5_spread_e2e")
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    hist_records = [
        {
            "source": "offline_fixture",
            "exchange": "binance",
            "market_type": "perp",
            "symbol": "BTCUSDT",
            "data_type": "spread",
            "timeframe": "1m",
            "event_time": t0 - timedelta(minutes=6 - i),
            "available_time": t0 - timedelta(minutes=6 - i),
            "received_time": t0 - timedelta(minutes=6 - i) + timedelta(seconds=1),
            "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1",
            "is_final": True,
            "bid_price": "99990",
            "ask_price": "100010",
            "spread": "20",
        }
        for i in range(5)
    ]
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="spread", timeframe="1m", records=hist_records,
    )

    # 10 bps == 5x of 2 bps -> 不触发
    t_ok = t0
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="spread", timeframe="1m",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "spread", "timeframe": "1m", "event_time": t_ok, "available_time": t_ok,
            "received_time": t_ok + timedelta(seconds=1), "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1", "is_final": True,
            "bid_price": "99950", "ask_price": "100050", "spread": "100",
        }],
    )
    mon = DataQualityMonitor(abnormal_spread_multiplier=Decimal("5"))
    qs = DataQualityStore(tmp_path / "dq_spread_r5.sqlite")
    rep_ok = mon.evaluate_realtime_spread_from_store(
        st, exchange="binance", market_type="perp", symbol="BTCUSDT",
        now=t_ok + timedelta(seconds=5), last_heartbeat_time=t_ok,
        actor_role=ActorRole.STRATEGIST_AGENT, quality_store=qs,
    )
    assert rep_ok.status == DataQualityStatus.HEALTHY
    assert rep_ok.query_mode == PITQueryMode.OBSERVED_AS_OF.value
    expected_zone = st.resolve_trusted_zone(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="spread", timeframe="1m",
    ).value
    assert rep_ok.trusted_data_zone == expected_zone

    # 11 bps > 5x of 2 bps -> CRITICAL（验证未将 20 当作 20 bps）
    t_bad = t0 + timedelta(minutes=1)
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="spread", timeframe="1m",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "spread", "timeframe": "1m", "event_time": t_bad, "available_time": t_bad,
            "received_time": t_bad + timedelta(seconds=1), "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1", "is_final": True,
            "bid_price": "99945", "ask_price": "100055", "spread": "110",
        }],
    )
    rep_bad = mon.evaluate_realtime_spread_from_store(
        st, exchange="binance", market_type="perp", symbol="BTCUSDT",
        now=t_bad + timedelta(seconds=5), last_heartbeat_time=t_bad,
        actor_role=ActorRole.STRATEGIST_AGENT, quality_store=qs,
    )
    assert rep_bad.status == DataQualityStatus.UNHEALTHY
    assert any(a.anomaly_type == AnomalyType.ABNORMAL_SPREAD and a.severity.value == "CRITICAL" for a in rep_bad.anomalies)

    qs2 = DataQualityStore(tmp_path / "dq_spread_r5.sqlite")
    loaded = qs2.get_report(rep_bad.report_id)
    assert loaded is not None
    assert loaded.report_content_digest == rep_bad.report_content_digest
    assert loaded.threshold_policy_digest == mon.threshold_policy_digest()


def test_r5_acc_02_apply_verified_settlement_positive_e2e_and_replay(tmp_path: Path) -> None:
    """R5 FINAL-P0-03-B: apply_verified_settlement() 正式正向 E2E (-1.00 -> -1.01, delta=-0.01, 旧价重放=0)。"""
    st, ing = _setup(tmp_path, "r5_pos_e2e")
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="funding_rate", timeframe="8h",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "funding_rate", "timeframe": "8h", "event_time": t0, "available_time": t0,
            "received_time": t0 + timedelta(seconds=5), "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1", "is_final": True, "rate_kind": "SETTLED", "funding_rate": Decimal("0.0001"),
        }],
    )
    mark_base = {
        "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "mark_price", "timeframe": "snapshot", "event_time": t0, "available_time": t0,
        "availability_basis": "OBSERVED_LIVE", "data_version": "v1", "is_final": True,
    }
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="mark_price", timeframe="snapshot",
        records=[{**mark_base, "mark_price": Decimal("10000"), "received_time": t0 + timedelta(seconds=8)}],
    )
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="mark_price", timeframe="snapshot",
        records=[{**mark_base, "mark_price": Decimal("10100"), "received_time": t0 + timedelta(seconds=20)}],
    )
    f_row = st.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h",
        decision_time=t0 + timedelta(seconds=25), actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.OBSERVED_AS_OF,
    )[0]
    m_v1 = st.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="mark_price", timeframe="snapshot",
        decision_time=t0 + timedelta(seconds=10), actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.OBSERVED_AS_OF,
    )[0]
    m_v2 = st.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="mark_price", timeframe="snapshot",
        decision_time=t0 + timedelta(seconds=25), actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.OBSERVED_AS_OF,
    )[0]

    calc = FundingCashflowCalculator()
    pos = FundingPositionSnapshot("p_r5", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
    r1, d1 = calc.apply_verified_settlement(funding_record=f_row, mark_price_record=m_v1, position=pos)
    r2, d2 = calc.apply_verified_settlement(funding_record=f_row, mark_price_record=m_v2, position=pos)
    r_old, d_old = calc.apply_verified_settlement(funding_record=f_row, mark_price_record=m_v1, position=pos)
    assert r1.funding_cashflow == Decimal("-1.00") and d1 == Decimal("-1.00")
    assert r2.funding_cashflow == Decimal("-1.01") and d2 == Decimal("-0.01")
    assert r_old.funding_cashflow == Decimal("-1.01") and d_old == Decimal("0")


def test_r5_acc_03_funding_coverage_digest_and_d44d76c_legacy_schema(tmp_path: Path) -> None:
    """R5 P26-P1-02: COVERAGE_UNVERIFIED 持久化重开校验、篡改拦截与等效 d44d76c 旧 Schema 检测。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    mon = DataQualityMonitor()
    qs = DataQualityStore(tmp_path / "dq_cov.sqlite")
    rep = mon.evaluate_series(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="funding_rate", timeframe="8h",
        window_start=t0, window_end=t0 + timedelta(hours=8),
        records=[{
            "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "funding_rate", "timeframe": "8h",
            "event_time": t0, "available_time": t0, "received_time": t0 + timedelta(seconds=5),
            "rate_kind": "SETTLED", "funding_interval_status": "UNKNOWN",
            "data_version": "v1", "content_hash": "hash_settled_cov",
        }],
        evaluated_at=t0 + timedelta(hours=1),
    )
    assert rep.coverage_verified is False and rep.coverage_status == "COVERAGE_UNVERIFIED"
    qs.record_report(rep)
    qs2 = DataQualityStore(tmp_path / "dq_cov.sqlite")
    loaded = qs2.get_report(rep.report_id)
    assert loaded is not None and loaded.coverage_verified is False and loaded.coverage_status == "COVERAGE_UNVERIFIED"

    con = sqlite3.connect(str(qs.db_path))
    try:
        con.execute("UPDATE quality_reports SET coverage_verified = 1 WHERE report_id = ?", [rep.report_id])
        con.commit()
    finally:
        con.close()
    with pytest.raises(DataConflictError):
        DataQualityStore(tmp_path / "dq_cov.sqlite").get_report(rep.report_id)

    legacy = tmp_path / "d44d76c.sqlite"
    con = sqlite3.connect(str(legacy))
    try:
        con.executescript(
            """
            CREATE TABLE quality_reports (
                report_id TEXT PRIMARY KEY,
                exchange TEXT NOT NULL,
                report_content_digest TEXT NOT NULL DEFAULT '',
                query_mode TEXT,
                trusted_data_zone TEXT,
                threshold_policy_digest TEXT NOT NULL DEFAULT ''
            );
            CREATE TABLE quality_anomalies (
                report_id TEXT NOT NULL,
                anomaly_id TEXT NOT NULL,
                PRIMARY KEY (report_id, anomaly_id)
            );
            """
        )
        con.commit()
    finally:
        con.close()
    with pytest.raises(DataContractError, match="MIGRATION_REQUIRED"):
        DataQualityStore(legacy)
