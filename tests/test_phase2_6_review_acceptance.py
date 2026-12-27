"""PHASE 2.6 首次审查补充验收测试（新鲜度/心跳/5倍价差防泄漏、触发器原子回滚、非法阈值拒绝、身份混拼）。"""

from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from data.contracts import DataContractError
from data.validation import (
    AnomalySeverity,
    AnomalyType,
    DataQualityMonitor,
    DataQualityStore,
)


def test_p26_acc_01_freshness_heartbeat_and_spread_5x_no_leak() -> None:
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    mon = DataQualityMonitor()

    # 60s realtime freshness
    assert mon.check_realtime_freshness(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="spread", last_event_time=t0, now=t0 + timedelta(seconds=59)) is None
    stale = mon.check_realtime_freshness(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="spread", last_event_time=t0, now=t0 + timedelta(seconds=61))
    assert stale is not None and stale.anomaly_type == AnomalyType.STALE_MARKET_DATA

    # 120s heartbeat timeout
    assert mon.check_heartbeat(exchange="binance", market_type="perp", last_heartbeat_time=t0, now=t0 + timedelta(seconds=119)) is None
    hb = mon.check_heartbeat(exchange="binance", market_type="perp", last_heartbeat_time=t0, now=t0 + timedelta(seconds=121))
    assert hb is not None and hb.anomaly_type == AnomalyType.HEARTBEAT_TIMEOUT

    # 5x spread anomaly using strictly pre-cutoff baseline (future huge spreads excluded!)
    samples = [
        {"event_time": t0 - timedelta(minutes=10 - i), "available_time": t0 - timedelta(minutes=10 - i), "received_time": t0 - timedelta(minutes=10 - i), "spread_bps": Decimal("2")}
        for i in range(5)
    ] + [
        {"event_time": t0 - timedelta(minutes=1), "available_time": t0 + timedelta(minutes=5), "received_time": t0 + timedelta(minutes=5), "spread_bps": Decimal("500")}
    ]
    assert mon.check_spread_anomaly(exchange="binance", market_type="perp", symbol="BTCUSDT", current_spread=Decimal("10"), current_time=t0, historical_samples=samples, decision_time=t0) is None
    anom = mon.check_spread_anomaly(exchange="binance", market_type="perp", symbol="BTCUSDT", current_spread=Decimal("11"), current_time=t0, historical_samples=samples, decision_time=t0)
    assert anom is not None and anom.anomaly_type == AnomalyType.ABNORMAL_SPREAD and anom.severity == AnomalySeverity.CRITICAL


def test_p26_acc_02_report_sqlite_trigger_atomic_rollback(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    mon = DataQualityMonitor()
    rep = mon.evaluate_series(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t0 + timedelta(hours=2), records=[], evaluated_at=t0 + timedelta(hours=3),
    )
    qs = DataQualityStore(tmp_path / "dq_tx.sqlite")
    con = sqlite3.connect(str(qs.db_path))
    try:
        con.execute("CREATE TRIGGER fail_qa BEFORE INSERT ON quality_anomalies BEGIN SELECT RAISE(ABORT, 'FAIL_QA'); END;")
        con.commit()
    finally:
        con.close()

    with pytest.raises(Exception):
        qs.record_report(rep)
    assert qs.get_report(rep.report_id) is None


def test_p26_acc_03_invalid_thresholds_and_identity_mismatch() -> None:
    for bad in (True, Decimal("NaN"), Decimal("Infinity"), Decimal("-1")):
        with pytest.raises(DataContractError):
            DataQualityMonitor(max_latency_seconds=bad)  # type: ignore[arg-type]

    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    mon = DataQualityMonitor()
    rep = mon.evaluate_series(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t0 + timedelta(hours=1),
        records=[{"exchange": "binance", "market_type": "perp", "symbol": "ETHUSDT", "data_type": "ohlcv", "timeframe": "1h", "event_time": t0}],
        evaluated_at=t0 + timedelta(hours=2),
    )
    assert any(a.anomaly_type == AnomalyType.IDENTITY_MISMATCH for a in rep.anomalies)
