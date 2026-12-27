"""PHASE 2.6 第二次独立审查补充正式验收测试（双截止审计视图、判别性价差防泄漏、旧库 MIGRATION_REQUIRED 与权限拒绝）。"""

from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole, SecurityViolationError
from data.collectors.base import initialize_trusted_data_store
from data.collectors.ingestion import MarketIngestionService
from data.contracts import DataContractError
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode
from data.validation import (
    AnomalySeverity,
    AnomalyType,
    DataQualityMonitor,
    DataQualityStore,
)


def _setup(tmp_path: Path, name: str) -> tuple[DuckDBParquetStore, MarketIngestionService]:
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return st, MarketIngestionService(st)


def test_p26_r2_acc_01_audit_view_dual_cutoff_and_pit_unchanged(tmp_path: Path) -> None:
    """P26-P0-02: research_as_of / data_cutoff 独立裁剪修订至 0，同时策略 PIT 仍只返回单条权威版本。"""
    st, ing = _setup(tmp_path, "r2_dual")
    t_open = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t_close = datetime(2026, 12, 1, 1, 0, tzinfo=timezone.utc)
    base = {
        "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "ohlcv", "timeframe": "1h", "event_time": t_open, "open_time": t_open, "close_time": t_close,
        "available_time": t_close, "availability_basis": "OBSERVED_LIVE", "data_version": "v1", "is_final": True,
        "open": Decimal("90000"), "high": Decimal("90500"), "low": Decimal("89800"), "volume": Decimal("10"),
    }
    ing.ingest_records(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h", records=[{**base, "close": Decimal("90100"), "received_time": datetime(2026, 12, 1, 1, 0, 5, tzinfo=timezone.utc)}])
    ing.ingest_records(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h", records=[{**base, "close": Decimal("90200"), "received_time": datetime(2026, 12, 1, 1, 10, 0, tzinfo=timezone.utc)}])
    ing.ingest_records(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h", records=[{**base, "close": Decimal("90100"), "received_time": datetime(2026, 12, 1, 1, 20, 0, tzinfo=timezone.utc)}])

    # Strategy PIT remains strictly 1 authoritative row (v3)
    pit_rows = st.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=datetime(2026, 12, 1, 1, 25, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.OBSERVED_AS_OF,
    )
    assert len(pit_rows) == 1 and pit_rows[0]["data_version"] == "v3"

    mon = DataQualityMonitor()
    r_ra = mon.evaluate_partition_from_store(
        st, exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        window_start=t_open, window_end=t_close,
        decision_time=datetime(2026, 12, 1, 1, 25, tzinfo=timezone.utc),
        research_as_of=datetime(2026, 12, 1, 1, 5, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
    )
    r_dc = mon.evaluate_partition_from_store(
        st, exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        window_start=t_open, window_end=t_close,
        decision_time=datetime(2026, 12, 1, 1, 25, tzinfo=timezone.utc),
        data_cutoff=datetime(2026, 12, 1, 1, 5, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
    )
    assert r_ra.revision_count == 0
    assert r_dc.revision_count == 0


def test_p26_r2_acc_02_discriminating_spread_future_exclusion() -> None:
    """P26-P1-01: 历史 1,2,3,4,5 bps + 未来 500 bps + 当前 16 bps -> 正确排除未来基准 3 -> 阈值 15 触发 CRITICAL。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    mon = DataQualityMonitor()
    samples = [
        {"event_time": t0 - timedelta(minutes=10 - i), "available_time": t0 - timedelta(minutes=10 - i), "received_time": t0 - timedelta(minutes=10 - i), "spread_bps": Decimal(str(i + 1))}
        for i in range(5)
    ] + [
        {"event_time": t0 - timedelta(minutes=1), "available_time": t0 + timedelta(minutes=5), "received_time": t0 + timedelta(minutes=5), "spread_bps": Decimal("500")}
    ]
    anom = mon.check_spread_anomaly(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        current_spread=Decimal("16"), current_time=t0,
        historical_samples=samples, decision_time=t0,
    )
    assert anom is not None and anom.anomaly_type == AnomalyType.ABNORMAL_SPREAD
    assert anom.severity == AnomalySeverity.CRITICAL
    assert anom.threshold == Decimal("15")


def test_p26_r2_acc_03_legacy_single_pk_quality_db_raises_migration_required(tmp_path: Path) -> None:
    """P26-P0-01: 旧版单主键 quality_anomalies 数据库触发 MIGRATION_REQUIRED 且不清库。"""
    db_path = tmp_path / "legacy_dq.sqlite"
    con = sqlite3.connect(str(db_path))
    try:
        con.execute("CREATE TABLE quality_anomalies (anomaly_id TEXT PRIMARY KEY, report_id TEXT NOT NULL)")
        con.execute("INSERT INTO quality_anomalies VALUES ('a1', 'r1')")
        con.commit()
    finally:
        con.close()

    with pytest.raises(DataContractError, match="MIGRATION_REQUIRED"):
        DataQualityStore(db_path)

    con = sqlite3.connect(str(db_path))
    try:
        assert con.execute("SELECT COUNT(*) FROM quality_anomalies").fetchone()[0] == 1
    finally:
        con.close()


def test_p26_r2_acc_04_unauthorized_role_rejected_no_report_written(tmp_path: Path) -> None:
    """P26-P0-04: 未注册受信任资源或越权访问被拒绝，无正式报告写入副作用。"""
    st = DuckDBParquetStore(tmp_path / "unauth.duckdb", tmp_path / "pq_unauth")
    qs = DataQualityStore(tmp_path / "dq_u.sqlite")
    mon = DataQualityMonitor()
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    with pytest.raises(SecurityViolationError):
        mon.evaluate_partition_from_store(
            st, exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            window_start=t0, window_end=t0 + timedelta(hours=1),
            decision_time=t0 + timedelta(hours=2), actor_role=ActorRole.HUNTER_AGENT, quality_store=qs,
        )
    assert qs.list_anomalies() == []
