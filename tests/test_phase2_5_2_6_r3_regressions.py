"""PHASE 2.5 / PHASE 2.6 最终限定收尾补丁（R3）前置失败回归测试。"""

from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole
from data.collectors.base import initialize_trusted_data_store
from data.contracts import DataConflictError, DataContractError
from data.derivatives import (
    FundingCashflowCalculator,
    FundingPositionSnapshot,
    FundingSettlementEvent,
    FundingSettlementEventFactory,
    SettlementPriceEvidence,
)
from data.storage.duckdb_store import DuckDBParquetStore
from data.validation import (
    DataQualityMonitor,
    DataQualityStore,
)


def _setup_store(tmp_path: Path, name: str) -> DuckDBParquetStore:
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return st


def test_r3_cl_01_explicit_rev_num_mismatch_rejected() -> None:
    """P2.5 FINAL-P0-03-A: 合法 v1 不允许外部强行指定 funding_revision_num=999 或 price_revision_num=999。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    with pytest.raises(DataContractError):
        FundingSettlementEventFactory.from_settled_record(
            {
                "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
                "timeframe": "8h", "funding_time": t0, "available_time": t0,
                "rate_kind": "SETTLED", "funding_rate": Decimal("0.0001"), "data_version": "v1",
            },
            funding_revision_num=999,
        )
    with pytest.raises(DataContractError):
        SettlementPriceEvidence.from_mark_price_record(
            {
                "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
                "data_type": "mark_price", "is_final": True, "mark_price": Decimal("10000"),
                "close_time": t0, "available_time": t0, "data_version": "v1", "revision_id": "rev_m1",
            },
            price_revision_num=999,
        )


def test_r3_cl_02_cross_chain_same_content_updates_authoritative_order() -> None:
    """P2.5 FINAL-P0-03-B: e1(unknown, 0.0001) -> e3(8h, 0.0001) -> late e2(8h, 0.0002)，最终费用仍为 -1。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    calc = FundingCashflowCalculator()
    pos = FundingPositionSnapshot("p1", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
    e1 = FundingSettlementEvent("binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=5), "SETTLED", Decimal("0.0001"), Decimal("10000"), "mark_price", t0, "id1", "unknown:v1", "OBSERVED_LIVE", 1, economic_revision_num=1)
    e3 = FundingSettlementEvent("binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=15), "SETTLED", Decimal("0.0001"), Decimal("10000"), "mark_price", t0, "id3", "8h:v1", "OBSERVED_LIVE", 1, economic_revision_num=3)
    e2 = FundingSettlementEvent("binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=20), "SETTLED", Decimal("0.0002"), Decimal("10000"), "mark_price", t0, "id2", "8h:v2", "OBSERVED_LIVE", 2, economic_revision_num=2)

    _, d1 = calc.apply_or_adjust(event=e1, position=pos)
    _, d3 = calc.apply_or_adjust(event=e3, position=pos)
    _, d2 = calc.apply_or_adjust(event=e2, position=pos)
    assert d1 == Decimal("-1") and d3 == Decimal("0") and d2 == Decimal("0")
    assert calc.total_applied_cashflow() == Decimal("-1")


def test_r3_cl_03_report_tampered_anomaly_fails_digest_on_reopen(tmp_path: Path) -> None:
    """P2.6 P26-P0-01-B: 持久化后篡改/删除异常明细，重开读取必须抛 DataConflictError。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    mon = DataQualityMonitor()
    qs = DataQualityStore(tmp_path / "dq_tamper.sqlite")
    rep = mon.evaluate_series(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t0 + timedelta(hours=2),
        records=[], evaluated_at=t0 + timedelta(hours=3),
    )
    qs.record_report(rep)
    con = sqlite3.connect(str(qs.db_path))
    try:
        con.execute("DELETE FROM quality_anomalies WHERE report_id = ?", [rep.report_id])
        con.commit()
    finally:
        con.close()
    qs2 = DataQualityStore(tmp_path / "dq_tamper.sqlite")
    with pytest.raises(DataConflictError):
        qs2.get_report(rep.report_id)


def test_r3_cl_04_fc9c9df_legacy_quality_reports_schema_raises_migration_required(tmp_path: Path) -> None:
    """P2.6 P26-P0-01-C: 等效 fc9c9df 旧 DDL（复合主键但缺 report_content_digest/query_mode/trusted_data_zone）触发 MIGRATION_REQUIRED。"""
    db_path = tmp_path / "fc9c9df.sqlite"
    con = sqlite3.connect(str(db_path))
    try:
        con.executescript(
            """
            CREATE TABLE quality_reports (
                report_id TEXT PRIMARY KEY,
                exchange TEXT NOT NULL
            );
            CREATE TABLE quality_anomalies (
                report_id TEXT NOT NULL,
                anomaly_id TEXT NOT NULL,
                PRIMARY KEY (report_id, anomaly_id)
            );
            INSERT INTO quality_reports VALUES ('r1', 'binance');
            """
        )
        con.commit()
    finally:
        con.close()
    with pytest.raises(DataContractError, match="MIGRATION_REQUIRED"):
        DataQualityStore(db_path)


def test_r3_cl_05_evaluate_partition_populates_query_mode_and_trusted_zone(tmp_path: Path) -> None:
    """P2.6 P26-P1-02: evaluate_partition_from_store() 必须填充 query_mode 与 trusted_data_zone。"""
    st = _setup_store(tmp_path, "ctx")
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    mon = DataQualityMonitor()
    rep = mon.evaluate_partition_from_store(
        st, exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t0 + timedelta(hours=1),
        decision_time=t0 + timedelta(hours=2), actor_role=ActorRole.STRATEGIST_AGENT,
    )
    assert rep.query_mode == "OBSERVED_AS_OF"
    assert rep.trusted_data_zone is not None and rep.trusted_data_zone != ""
