"""PHASE 2.6 数据质量与异常监控回归测试。"""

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
from data.storage.duckdb_store import DuckDBParquetStore
from data.validation import (
    AnomalySeverity,
    AnomalyType,
    DataQualityMonitor,
    DataQualityStatus,
    DataQualityStore,
)


def _bar(
    t_open: datetime,
    *,
    o: str = "90000",
    h: str = "90200",
    l: str = "89800",
    c: str = "90100",
    v: str = "10",
    ver: str = "v1",
    vnum: int = 1,
    chash: str = "h1",
    rx_delay_s: int = 5,
) -> dict:
    t_close = t_open + timedelta(hours=1)
    return {
        "exchange": "binance",
        "market_type": "perp",
        "symbol": "BTCUSDT",
        "data_type": "ohlcv",
        "timeframe": "1h",
        "event_time": t_open,
        "open_time": t_open,
        "close_time": t_close,
        "available_time": t_close,
        "received_time": t_close + timedelta(seconds=rx_delay_s),
        "data_version": ver,
        "data_version_num": vnum,
        "content_hash": chash,
        "open": Decimal(o),
        "high": Decimal(h),
        "low": Decimal(l),
        "close": Decimal(c),
        "volume": Decimal(v),
    }


def test_p26_01_healthy_series_and_exact_completeness() -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    bars = [_bar(t0 + timedelta(hours=i)) for i in range(4)]
    mon = DataQualityMonitor()
    rep = mon.evaluate_series(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t0 + timedelta(hours=4),
        records=bars, evaluated_at=t0 + timedelta(hours=5),
    )
    assert rep.status == DataQualityStatus.HEALTHY
    assert rep.expected_slots == 4 and rep.observed_slots == 4 and rep.missing_slots == 0
    assert rep.completeness_ratio == Decimal("1")
    assert rep.anomalies == ()


def test_p26_02_missing_duplicate_late_revision_detection() -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    # Missing t0+1h, duplicate t0, revision on t0+2h, late arrival on t0+3h
    bars = [
        _bar(t0, rx_delay_s=5),
        _bar(t0, rx_delay_s=5),  # exact duplicate
        _bar(t0 + timedelta(hours=2), ver="v1", vnum=1, chash="ha"),
        _bar(t0 + timedelta(hours=2), ver="v2", vnum=2, chash="hb", c="90150"),  # revision
        _bar(t0 + timedelta(hours=3), rx_delay_s=300),  # late (> 120s)
    ]
    mon = DataQualityMonitor(max_latency_seconds=Decimal("120"))
    rep = mon.evaluate_series(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t0 + timedelta(hours=4),
        records=bars, evaluated_at=t0 + timedelta(hours=5),
    )
    types = {a.anomaly_type for a in rep.anomalies}
    assert AnomalyType.MISSING_SLOT in types
    assert AnomalyType.DUPLICATE_EVENT in types
    assert AnomalyType.REVISION_DETECTED in types
    assert AnomalyType.LATE_ARRIVAL in types
    assert rep.missing_slots == 1
    assert rep.duplicate_count == 1
    assert rep.revision_count == 1
    assert rep.late_count == 1
    assert rep.completeness_ratio == Decimal("0.75")
    assert rep.status == DataQualityStatus.UNHEALTHY  # 0.75 < 0.95


def test_p26_03_ohlc_integrity_price_jump_zero_vol_and_misaligned() -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    bars = [
        _bar(t0, v="0"),
        _bar(t0 + timedelta(hours=1), o="90000", h="89000", l="88000", c="90000", v="0"),  # bad OHLC h < o
        _bar(t0 + timedelta(hours=2), o="120000", h="121000", l="119000", c="120000", v="0"),  # >20% jump + 3rd zero vol
        _bar(t0 + timedelta(hours=3, minutes=15), v="5"),  # misaligned UTC bucket
    ]
    mon = DataQualityMonitor(max_jump_ratio=Decimal("0.20"), max_consecutive_zero_vol=3)
    rep = mon.evaluate_series(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t0 + timedelta(hours=4),
        records=bars, evaluated_at=t0 + timedelta(hours=5),
    )
    types = {a.anomaly_type for a in rep.anomalies}
    assert AnomalyType.OHLC_INTEGRITY in types
    assert AnomalyType.PRICE_JUMP in types
    assert AnomalyType.ZERO_VOLUME_STALE in types
    assert AnomalyType.TIMESTAMP_MISALIGNED in types
    assert rep.critical_count >= 2
    assert rep.status == DataQualityStatus.UNHEALTHY


def test_p26_04_no_data_snapshot_and_clock_skew() -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    mon = DataQualityMonitor(max_clock_skew_seconds=Decimal("5"))
    rep = mon.evaluate_series(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="open_interest", timeframe="snapshot",
        window_start=t0, window_end=t0 + timedelta(hours=1),
        records=[], evaluated_at=t0 + timedelta(hours=2),
    )
    assert rep.status == DataQualityStatus.NO_DATA
    assert rep.completeness_ratio is None  # NEVER silent 0

    assert mon.check_clock_skew(exchange="binance", market_type="perp", offset_seconds=Decimal("2"), detected_at=t0) is None
    warn = mon.check_clock_skew(exchange="binance", market_type="perp", offset_seconds=Decimal("7"), detected_at=t0)
    crit = mon.check_clock_skew(exchange="binance", market_type="perp", offset_seconds=Decimal("15"), detected_at=t0)
    assert warn is not None and warn.severity == AnomalySeverity.WARNING
    assert crit is not None and crit.severity == AnomalySeverity.CRITICAL

    with pytest.raises(DataContractError):
        mon.evaluate_series(
            exchange="binance", market_type="perp", symbol="BTCUSDT",
            data_type="ohlcv", timeframe="1h",
            window_start=t0.replace(tzinfo=None), window_end=t0 + timedelta(hours=1),
            records=[],
        )


def test_p26_05_store_integration_and_sqlite_persistence_reopen(tmp_path: Path) -> None:
    st = DuckDBParquetStore(tmp_path / "p26.duckdb", tmp_path / "pq_p26")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    rec = {
        "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "ohlcv", "timeframe": "1h", "event_time": t0, "open_time": t0,
        "close_time": t0 + timedelta(hours=1), "available_time": t0 + timedelta(hours=1),
        "received_time": t0 + timedelta(hours=1, seconds=5), "availability_basis": "OBSERVED_LIVE",
        "data_version": "v1", "is_final": True,
        "open": Decimal("90000"), "high": Decimal("90200"), "low": Decimal("89800"),
        "close": Decimal("90100"), "volume": Decimal("100"),
    }
    ing.ingest_records(exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h", records=[rec])

    qstore = DataQualityStore(tmp_path / "dq.sqlite")
    mon = DataQualityMonitor()
    rep = mon.evaluate_partition_from_store(
        st,
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t0 + timedelta(hours=2),
        decision_time=t0 + timedelta(hours=3),
        actor_role=ActorRole.SYSTEM_CORE,
        quality_store=qstore,
    )
    assert rep.expected_slots == 2 and rep.observed_slots == 1 and rep.missing_slots == 1
    assert rep.status == DataQualityStatus.UNHEALTHY

    # Reopen DataQualityStore and verify persisted report & anomaly event
    qstore2 = DataQualityStore(tmp_path / "dq.sqlite")
    loaded = qstore2.get_report(rep.report_id)
    assert loaded is not None
    assert loaded.completeness_ratio == Decimal("0.5")
    assert len(loaded.anomalies) == 1
    assert qstore2.list_anomalies(symbol="BTCUSDT", anomaly_type=AnomalyType.MISSING_SLOT)
