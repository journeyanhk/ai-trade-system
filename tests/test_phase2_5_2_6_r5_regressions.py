"""PHASE 2.5 / PHASE 2.6 R5 — MINIMAL PRODUCTION BOUNDARY PATCH 前置失败回归测试。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole
from data.collectors.base import initialize_trusted_data_store
from data.collectors.ingestion import MarketIngestionService
from data.contracts import DataContractError
from data.derivatives import (
    FundingCashflowCalculator,
    FundingPositionSnapshot,
    SettlementPriceEvidence,
)
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode
from data.validation import DataQualityMonitor


def _setup(tmp_path: Path, name: str) -> tuple[DuckDBParquetStore, MarketIngestionService]:
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return st, MarketIngestionService(st)


def _ingest_funding_and_mark(tmp_path: Path, name: str) -> tuple[dict, dict, datetime]:
    st, ing = _setup(tmp_path, name)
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
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="mark_price", timeframe="snapshot",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "mark_price", "timeframe": "snapshot", "event_time": t0, "available_time": t0,
            "received_time": t0 + timedelta(seconds=8), "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1", "is_final": True, "mark_price": Decimal("10000"),
        }],
    )
    f_row = st.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h",
        decision_time=t0 + timedelta(seconds=15), actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.OBSERVED_AS_OF,
    )[0]
    m_row = st.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="mark_price", timeframe="snapshot",
        decision_time=t0 + timedelta(seconds=15), actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.OBSERVED_AS_OF,
    )[0]
    return f_row, m_row, t0


def test_r5_fail_01_tampered_mark_price_with_original_identity_rejected(tmp_path: Path) -> None:
    """P2.5 FINAL-P0-03-B: 正式 Mark PIT 记录仅修改 mark_price、保留原 revision_id 和 content_hash 必须拒绝。"""
    f_row, m_row, t0 = _ingest_funding_and_mark(tmp_path, "r5_tamper")
    tampered_mark = {**m_row, "mark_price": "99999"}
    calc = FundingCashflowCalculator()
    pos = FundingPositionSnapshot("p1", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
    with pytest.raises(DataContractError):
        calc.apply_verified_settlement(
            funding_record=f_row,
            mark_price_record=tampered_mark,
            position=pos,
            calculation_mode="OBSERVED_SETTLEMENT",
        )


def test_r5_fail_02_missing_hash_and_unverified_mark_basis_rejected(tmp_path: Path) -> None:
    """P2.5 FINAL-P0-03-B: 正式入口拒绝缺失 content_hash、不一致身份、以及 OBSERVED 搭配 UNVERIFIED_FINAL_ONLY Mark。"""
    f_row, m_row, t0 = _ingest_funding_and_mark(tmp_path, "r5_basis")
    calc = FundingCashflowCalculator()
    pos = FundingPositionSnapshot("p1", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")

    no_hash = {k: v for k, v in m_row.items() if k != "content_hash"}
    with pytest.raises(DataContractError):
        calc.apply_verified_settlement(funding_record=f_row, mark_price_record=no_hash, position=pos, calculation_mode="OBSERVED_SETTLEMENT")

    bad_hash = {**m_row, "content_hash": "deadbeef" * 8}
    with pytest.raises(DataContractError):
        calc.apply_verified_settlement(funding_record=f_row, mark_price_record=bad_hash, position=pos, calculation_mode="OBSERVED_SETTLEMENT")

    unverified_mark = {**m_row, "availability_basis": "UNVERIFIED_FINAL_ONLY"}
    with pytest.raises(DataContractError):
        calc.apply_verified_settlement(funding_record=f_row, mark_price_record=unverified_mark, position=pos, calculation_mode="OBSERVED_SETTLEMENT")


def test_r5_fail_03_formal_entry_requires_mark_evidence_record(tmp_path: Path) -> None:
    """P2.5 FINAL-P0-03-B: 正式非零持仓严禁脱离正式 Mark 记录/证据仅凭裸价格参数计算。"""
    f_row, _, t0 = _ingest_funding_and_mark(tmp_path, "r5_nopx")
    calc = FundingCashflowCalculator()
    pos = FundingPositionSnapshot("p1", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
    with pytest.raises(DataContractError):
        calc.apply_verified_settlement(
            funding_record=f_row,
            mark_price_record=None,
            position=pos,
            calculation_mode="OBSERVED_SETTLEMENT",
        )


def test_r5_fail_04_spread_bid_price_ask_price_and_realtime_zone_boundary() -> None:
    """P2.6 P26-P1-01: 正式 bid_price/ask_price 计算 2bps；手工快照不得冒充 LIVE_OBSERVATION；未来时间戳拒绝。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    mon = DataQualityMonitor(abnormal_spread_multiplier=Decimal("5"))
    samples = [
        {
            "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "event_time": t0 - timedelta(minutes=i + 1),
            "available_time": t0 - timedelta(minutes=i + 1),
            "received_time": t0 - timedelta(minutes=i + 1),
            "bid_price": "99990", "ask_price": "100010", "spread": "20",
        }
        for i in range(5)
    ]
    assert mon.check_spread_anomaly(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        current_spread=Decimal("10"), current_time=t0,
        historical_samples=samples, decision_time=t0,
    ) is None
    anom = mon.check_spread_anomaly(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        current_spread=Decimal("11"), current_time=t0,
        historical_samples=samples, decision_time=t0,
    )
    assert anom is not None and anom.severity.value == "CRITICAL"

    rep = mon.evaluate_realtime_snapshot(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        last_event_time=t0 - timedelta(seconds=10),
        last_heartbeat_time=t0 - timedelta(seconds=10),
        current_spread_bps=Decimal("2"),
        historical_samples=samples, now=t0,
    )
    assert rep.trusted_data_zone != "LIVE_OBSERVATION"

    # 未来时间戳不得被负年龄当成新鲜
    with pytest.raises(DataContractError):
        mon.check_realtime_freshness(
            exchange="binance", market_type="perp", symbol="BTCUSDT",
            data_type="spread", last_event_time=t0 + timedelta(seconds=30), now=t0,
        )


def test_r5_fail_05_funding_coverage_unverified_when_schedule_unknown() -> None:
    """P2.6 P26-P1-02: timeframe=8h 且 UNKNOWN 时，诊断完整率 100% 但不得声明可信覆盖完整。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    mon = DataQualityMonitor()
    rec = {
        "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "funding_rate", "timeframe": "8h",
        "event_time": t0, "available_time": t0, "received_time": t0 + timedelta(seconds=5),
        "rate_kind": "SETTLED", "funding_interval_status": "UNKNOWN",
        "data_version": "v1", "content_hash": "hash_settled_1",
    }
    rep = mon.evaluate_series(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="funding_rate", timeframe="8h",
        window_start=t0, window_end=t0 + timedelta(hours=8),
        records=[rec], evaluated_at=t0 + timedelta(hours=1),
    )
    assert rep.completeness_ratio == Decimal("1")
    assert rep.coverage_verified is False
    assert rep.coverage_status == "COVERAGE_UNVERIFIED"
