"""PHASE 2.6 首次独立源码审查前置失败回归测试。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from data.contracts import DataConflictError
from data.validation import (
    AnomalyType,
    DataQualityMonitor,
    DataQualityStore,
)


def _bar(t_open: datetime, *, c: str = "90100", v: str = "10", ver: str = "v1", vnum: int = 1, chash: str = "h1") -> dict:
    t_close = t_open + timedelta(hours=1)
    return {
        "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "ohlcv", "timeframe": "1h", "event_time": t_open,
        "open_time": t_open, "close_time": t_close, "available_time": t_close,
        "received_time": t_close + timedelta(seconds=5),
        "data_version": ver, "data_version_num": vnum, "content_hash": chash,
        "open": Decimal("90000"), "high": Decimal(max(90200, int(c))),
        "low": Decimal(min(89800, int(c))), "close": Decimal(c), "volume": Decimal(v),
    }


def test_p26_fail_01_repeated_anomaly_retained_in_both_reports(tmp_path: Path) -> None:
    """P26-P0-01: 同一缺失异常在报告 1 与报告 2 中均检测到，重开后两份报告必须各自保留完整明细。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    mon = DataQualityMonitor()
    qs = DataQualityStore(tmp_path / "dq.sqlite")
    r1 = mon.evaluate_series(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t0 + timedelta(hours=2), records=[_bar(t0)],
        evaluated_at=t0 + timedelta(hours=3),
    )
    r2 = mon.evaluate_series(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t0 + timedelta(hours=2), records=[_bar(t0)],
        evaluated_at=t0 + timedelta(hours=4),
    )
    qs.record_report(r1)
    qs.record_report(r2)
    qs2 = DataQualityStore(tmp_path / "dq.sqlite")
    assert len(qs2.get_report(r1.report_id).anomalies) == 1
    assert len(qs2.get_report(r2.report_id).anomalies) == 1


def test_p26_fail_02_report_id_conflict_must_not_overwrite(tmp_path: Path) -> None:
    """P26-P0-01: 相同 report_id 不同业务内容不得 INSERT OR REPLACE 静默覆盖。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    mon = DataQualityMonitor()
    qs = DataQualityStore(tmp_path / "dq_c.sqlite")
    r1 = mon.evaluate_series(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t0 + timedelta(hours=2), records=[_bar(t0)],
        evaluated_at=t0 + timedelta(hours=3),
    )
    qs.record_report(r1)
    from dataclasses import replace
    r_bad = replace(r1, warning_count=99)
    with pytest.raises(DataConflictError):
        qs.record_report(r_bad)


def test_p26_fail_03_unmatured_bar_not_counted_as_missing() -> None:
    """P26-P0-03: t0+1h 这根 K 线尚未收盘 (effective_cutoff = t0+1h30m)，不得算作缺失。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    mon = DataQualityMonitor()
    rep = mon.evaluate_series(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t0 + timedelta(hours=2), records=[_bar(t0)],
        evaluated_at=t0 + timedelta(hours=1, minutes=30),
    )
    assert rep.missing_slots == 0


def test_p26_fail_04_funding_indicative_and_settled_not_revisions() -> None:
    """P26-P0-04: 同一结算时间下 INDICATIVE 与 SETTLED 不得被误判为相互修订。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    mon = DataQualityMonitor()
    recs = [
        {"exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT", "data_type": "funding_rate", "timeframe": "unknown", "event_time": t0, "available_time": t0 - timedelta(minutes=30), "received_time": t0 - timedelta(minutes=29), "rate_kind": "INDICATIVE", "data_version": "v1", "content_hash": "ha"},
        {"exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT", "data_type": "funding_rate", "timeframe": "unknown", "event_time": t0, "available_time": t0, "received_time": t0 + timedelta(seconds=5), "rate_kind": "SETTLED", "data_version": "v1", "content_hash": "hb"},
    ]
    rep = mon.evaluate_series(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="unknown",
        window_start=t0 - timedelta(hours=1), window_end=t0 + timedelta(hours=1), records=recs,
        evaluated_at=t0 + timedelta(hours=1),
    )
    assert rep.revision_count == 0


def test_p26_fail_05_missing_slot_resets_zero_volume_and_skips_gap_jump() -> None:
    """P26-P1-02: 缺失槽位必须重置连续零成交量计数并跳过跨缺口单根跳价。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    bars = [
        _bar(t0, c="90000", v="0"),
        # Missing t0+1h
        _bar(t0 + timedelta(hours=2), c="130000", v="0"),
        _bar(t0 + timedelta(hours=3), c="130000", v="0"),
    ]
    mon = DataQualityMonitor(max_jump_ratio=Decimal("0.20"), max_consecutive_zero_vol=3)
    rep = mon.evaluate_series(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t0 + timedelta(hours=4), records=bars,
        evaluated_at=t0 + timedelta(hours=5),
    )
    types = {a.anomaly_type for a in rep.anomalies}
    assert AnomalyType.ZERO_VOLUME_STALE not in types
    assert AnomalyType.PRICE_JUMP not in types


def test_p26_fail_06_duplicate_and_revision_separated_same_slot() -> None:
    """P26-P1-02: 同一槽位 [v1 A, v1 A, v2 B] 必须分离 duplicate_count=1 与 revision_count=1。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    bars = [
        _bar(t0, ver="v1", vnum=1, chash="ha"),
        _bar(t0, ver="v1", vnum=1, chash="ha"),
        _bar(t0, ver="v2", vnum=2, chash="hb", c="90150"),
    ]
    mon = DataQualityMonitor()
    rep = mon.evaluate_series(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t0 + timedelta(hours=1), records=bars,
        evaluated_at=t0 + timedelta(hours=2),
    )
    assert rep.duplicate_count == 1
    assert rep.revision_count == 1
