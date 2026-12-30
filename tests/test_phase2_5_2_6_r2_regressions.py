"""PHASE 2.5 最终收尾 & PHASE 2.6 第二次独立审查前置失败回归测试。"""

from __future__ import annotations

from dataclasses import replace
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
    FundingSettlementEvent,
    FundingSettlementEventFactory,
    SettlementPriceEvidence,
)
from data.storage.duckdb_store import DuckDBParquetStore
from data.validation import (
    AnomalySeverity,
    AnomalyType,
    DataAnomalyEvent,
    DataQualityMonitor,
    DataQualityReport,
    DataQualityStatus,
    DataQualityStore,
)


def _setup(tmp_path: Path, name: str) -> tuple[DuckDBParquetStore, MarketIngestionService]:
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return st, MarketIngestionService(st)


def test_r2_fail_01_explicit_rev_num_must_not_bypass_invalid_data_version() -> None:
    """P2.5 FINAL-P0-03-A: 即使传入显式 funding_revision_num=1，非法 data_version 也必须拒绝。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    with pytest.raises(DataContractError):
        FundingSettlementEventFactory.from_settled_record(
            {
                "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
                "funding_time": t0, "available_time": t0, "rate_kind": "SETTLED",
                "funding_rate": Decimal("0.0001"), "data_version": "INVALID_VER",
            },
            funding_revision_num=1,
        )


def test_r2_fail_02_f2p1_to_f1p2_joint_conflict() -> None:
    """P2.5 FINAL-P0-03-B: 已采用 F2/P1，新输入 F1/P2 必须显式冲突（不得静默返回旧值掩盖交叉修订）。"""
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
    calc = FundingCashflowCalculator()
    pos = FundingPositionSnapshot("p1", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
    ev_f2_p1 = FundingSettlementEvent(
        "binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=12),
        "SETTLED", Decimal("0.0002"), None, None, None, "e1", "8h:v2", "OBSERVED_LIVE", 2, price_evidence=px_v1,
    )
    ev_f1_p2 = FundingSettlementEvent(
        "binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=20),
        "SETTLED", Decimal("0.0001"), None, None, None, "e1", "8h:v1", "OBSERVED_LIVE", 1, price_evidence=px_v2,
    )
    calc.apply_or_adjust(event=ev_f2_p1, position=pos)
    with pytest.raises(DataConflictError):
        calc.apply_or_adjust(event=ev_f1_p2, position=pos)


def test_r2_fail_03_same_report_id_different_anomaly_details_must_conflict(tmp_path: Path) -> None:
    """P2.6 P26-P0-01: 同 report_id、同统计数但异常明细不同（缺失 00:00 vs 缺失 01:00）必须拒绝覆盖。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    qs = DataQualityStore(tmp_path / "dq_dig.sqlite")
    a0 = DataAnomalyEvent(AnomalyType.MISSING_SLOT, AnomalySeverity.WARNING, "binance", "perp", "BTCUSDT", "ohlcv", "1h", t0, t1, "missing 00:00")
    a1 = DataAnomalyEvent(AnomalyType.MISSING_SLOT, AnomalySeverity.WARNING, "binance", "perp", "BTCUSDT", "ohlcv", "1h", t1, t1, "missing 01:00")
    r_a = DataQualityReport("binance", "perp", "BTCUSDT", "ohlcv", "1h", t0, t0 + timedelta(hours=2), t0 + timedelta(hours=3), DataQualityStatus.UNHEALTHY, 2, 1, 1, 0, 0, 0, 0, 1, Decimal("0.5"), anomalies=(a0,), report_id="dqr_fixed")
    r_b = replace(r_a, anomalies=(a1,))
    qs.record_report(r_a)
    with pytest.raises(DataConflictError):
        qs.record_report(r_b)


def test_r2_fail_04_evaluate_partition_detects_formal_revisions(tmp_path: Path) -> None:
    """P2.6 P26-P0-02: 正式 Ingestion v1(01:00:05) -> v2(01:10:00) -> v3(01:20:00)，质量视图识别 0/1/2 修订。"""
    st, ing = _setup(tmp_path, "p26_rev")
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

    mon = DataQualityMonitor()
    r1 = mon.evaluate_partition_from_store(st, exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h", window_start=t_open, window_end=t_close, decision_time=datetime(2026, 12, 1, 1, 5, tzinfo=timezone.utc), actor_role=ActorRole.STRATEGIST_AGENT)
    r2 = mon.evaluate_partition_from_store(st, exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h", window_start=t_open, window_end=t_close, decision_time=datetime(2026, 12, 1, 1, 15, tzinfo=timezone.utc), actor_role=ActorRole.STRATEGIST_AGENT)
    r3 = mon.evaluate_partition_from_store(st, exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h", window_start=t_open, window_end=t_close, decision_time=datetime(2026, 12, 1, 1, 25, tzinfo=timezone.utc), actor_role=ActorRole.STRATEGIST_AGENT)
    assert r1.revision_count == 0
    assert r2.revision_count == 1
    assert r3.revision_count == 2


def test_r2_fail_05_indicative_must_not_satisfy_settled_coverage() -> None:
    """P2.6 P26-P0-03: 08:00 仅存在 INDICATIVE，没有 SETTLED，不得判为完整覆盖。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    mon = DataQualityMonitor(receive_grace_seconds=Decimal("60"))
    ind = {
        "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "funding_rate", "timeframe": "8h", "event_time": t0,
        "available_time": t0 - timedelta(minutes=10), "received_time": t0 - timedelta(minutes=9),
        "rate_kind": "INDICATIVE", "data_version": "v1", "content_hash": "ha",
    }
    rep = mon.evaluate_series(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="funding_rate", timeframe="8h",
        window_start=t0, window_end=t0 + timedelta(hours=8),
        records=[ind], evaluated_at=t0 + timedelta(minutes=5),
    )
    assert rep.missing_slots == 1
    assert rep.status != DataQualityStatus.HEALTHY
