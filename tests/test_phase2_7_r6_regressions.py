"""PHASE 2.7 R6 — 真实旧质量库兼容性与输入摘要篡改前置失败回归测试（针对 8b9f5a0 基线）。"""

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
from data.storage.duckdb_store import DuckDBParquetStore
from data.validation import DataQualityMonitor, DataQualityStore


def test_r6_30a5d01_legacy_quality_db_missing_input_evidence_digest_column(tmp_path: Path) -> None:
    """等效 30a5d01 旧质量库（缺少 input_evidence_digest 列）重开必须明确 MIGRATION_REQUIRED 且不清空旧库。"""
    db_path = tmp_path / "legacy_30a5d01.sqlite"
    con = sqlite3.connect(str(db_path))
    try:
        con.executescript(
            """
            CREATE TABLE quality_reports (
                report_id TEXT PRIMARY KEY,
                exchange TEXT NOT NULL,
                market_type TEXT NOT NULL,
                symbol TEXT NOT NULL,
                data_type TEXT NOT NULL,
                timeframe TEXT NOT NULL,
                window_start TEXT NOT NULL,
                window_end TEXT NOT NULL,
                evaluated_at TEXT NOT NULL,
                status TEXT NOT NULL,
                expected_slots INTEGER NOT NULL,
                observed_slots INTEGER NOT NULL,
                missing_slots INTEGER NOT NULL,
                duplicate_count INTEGER NOT NULL,
                late_count INTEGER NOT NULL,
                revision_count INTEGER NOT NULL,
                critical_count INTEGER NOT NULL,
                warning_count INTEGER NOT NULL,
                completeness_ratio TEXT,
                theoretical_slots INTEGER NOT NULL DEFAULT 0,
                due_slots INTEGER NOT NULL DEFAULT 0,
                pending_slots INTEGER NOT NULL DEFAULT 0,
                detector_version TEXT NOT NULL DEFAULT 'dq_v2',
                decision_time TEXT,
                research_as_of TEXT,
                data_cutoff TEXT,
                effective_cutoff TEXT,
                report_content_digest TEXT NOT NULL DEFAULT '',
                query_mode TEXT,
                trusted_data_zone TEXT,
                threshold_policy_digest TEXT NOT NULL DEFAULT '',
                coverage_status TEXT NOT NULL DEFAULT 'VERIFIED',
                coverage_verified INTEGER NOT NULL DEFAULT 1
            );
            CREATE TABLE quality_anomalies (
                report_id TEXT NOT NULL,
                anomaly_id TEXT NOT NULL,
                PRIMARY KEY (report_id, anomaly_id)
            );
            INSERT INTO quality_reports (
                report_id, exchange, market_type, symbol, data_type, timeframe,
                window_start, window_end, evaluated_at, status,
                expected_slots, observed_slots, missing_slots, duplicate_count,
                late_count, revision_count, critical_count, warning_count,
                report_content_digest
            ) VALUES (
                'dqr_legacy_ok', 'binance', 'perp', 'BTCUSDT', 'ohlcv', '1h',
                '2026-12-01T07:00:00+00:00', '2026-12-01T08:00:00+00:00',
                '2026-12-01T08:05:00+00:00', 'HEALTHY',
                1, 1, 0, 0, 0, 0, 0, 0, 'legacy_digest_123'
            );
            """
        )
        con.commit()
    finally:
        con.close()

    with pytest.raises(DataContractError, match="MIGRATION_REQUIRED"):
        DataQualityStore(db_path)

    # 确认旧库未被清空
    con2 = sqlite3.connect(str(db_path))
    try:
        assert con2.execute("SELECT COUNT(*) FROM quality_reports").fetchone()[0] == 1
    finally:
        con2.close()


def test_r6_tampered_input_evidence_digest_rejected_on_reopen(tmp_path: Path) -> None:
    """R5 新报告人工修改/清空 input_evidence_digest 后，重开 DataQualityStore.get_report() 必须抛 DataConflictError。"""
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    t0 = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "ohlcv", "timeframe": "1h", "event_time": t0, "open_time": t0, "close_time": t1,
            "available_time": t1, "received_time": t1 + timedelta(seconds=5), "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1", "is_final": True, "open": Decimal("90000"), "high": Decimal("91000"),
            "low": Decimal("89000"), "close": Decimal("90100"), "volume": Decimal("10"),
        }],
    )
    qs = DataQualityStore(tmp_path / "dq.sqlite")
    rep = DataQualityMonitor().evaluate_partition_from_store(
        st, exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h", window_start=t0, window_end=t1,
        decision_time=t1 + timedelta(minutes=5), actor_role=ActorRole.STRATEGIST_AGENT, quality_store=qs,
    )
    con = sqlite3.connect(str(qs.db_path))
    con.execute("UPDATE quality_reports SET input_evidence_digest = '' WHERE report_id = ?", [rep.report_id])
    con.commit()
    con.close()
    with pytest.raises(DataConflictError):
        DataQualityStore(tmp_path / "dq.sqlite").get_report(rep.report_id)
