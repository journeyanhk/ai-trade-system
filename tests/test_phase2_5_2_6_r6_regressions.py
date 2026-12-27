"""PHASE 2.5 / PHASE 2.6 FINAL TWO-ISSUE CLOSURE PATCH 前置失败回归测试。"""

from __future__ import annotations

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
from data.validation import AnomalyType, DataQualityMonitor, DataQualityStatus, DataQualityStore


def _setup(tmp_path: Path, name: str) -> tuple[DuckDBParquetStore, MarketIngestionService]:
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return st, MarketIngestionService(st)


def test_r6_fail_01_different_mark_event_time_v2_must_not_override_0800_v1(tmp_path: Path) -> None:
    """P2.5 P0: 08:00 Mark v1(10000) 不得被 07:59 另一 Mark 事件的 v2(10100) 覆盖，最终累计费用保持 -1.00。"""
    st, ing = _setup(tmp_path, "r6_price_evt")
    t0800 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    t0759 = t0800 - timedelta(minutes=1)

    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="funding_rate", timeframe="8h",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "funding_rate", "timeframe": "8h", "event_time": t0800, "available_time": t0800,
            "received_time": t0800 + timedelta(seconds=5), "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1", "is_final": True, "rate_kind": "SETTLED", "funding_rate": Decimal("0.0001"),
        }],
    )
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="mark_price", timeframe="snapshot",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "mark_price", "timeframe": "snapshot", "event_time": t0800, "available_time": t0800,
            "received_time": t0800 + timedelta(seconds=6), "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1", "is_final": True, "mark_price": Decimal("10000"),
        }],
    )
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="mark_price", timeframe="snapshot",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "mark_price", "timeframe": "snapshot", "event_time": t0759, "available_time": t0759,
            "received_time": t0759 + timedelta(seconds=2), "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1", "is_final": True, "mark_price": Decimal("9950"),
        }],
    )
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="mark_price", timeframe="snapshot",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "mark_price", "timeframe": "snapshot", "event_time": t0759, "available_time": t0759,
            "received_time": t0759 + timedelta(seconds=10), "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1", "is_final": True, "mark_price": Decimal("10100"),
        }],
    )

    f_row = st.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h",
        decision_time=t0800 + timedelta(seconds=15), actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.OBSERVED_AS_OF,
    )[0]
    m_rows = st.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="mark_price", timeframe="snapshot",
        decision_time=t0800 + timedelta(seconds=15), actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.OBSERVED_AS_OF,
    )
    by_et = {r["event_time"]: r for r in m_rows}
    m_0800_v1 = by_et[t0800]
    m_0759_v2 = by_et[t0759]
    assert m_0800_v1["data_version"] == "v1" and m_0759_v2["data_version"] == "v2"

    calc = FundingCashflowCalculator()
    pos = FundingPositionSnapshot("p_r6", t0759 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
    r1, d1 = calc.apply_verified_settlement(funding_record=f_row, mark_price_record=m_0800_v1, position=pos)
    assert r1.funding_cashflow == Decimal("-1.00") and d1 == Decimal("-1.00")

    with pytest.raises((DataContractError, DataConflictError)):
        calc.apply_verified_settlement(funding_record=f_row, mark_price_record=m_0759_v2, position=pos)
    assert calc.total_applied_cashflow() == Decimal("-1.00")


def test_r6_fail_02_bounded_realtime_spread_baseline_excludes_old_20bps_samples(tmp_path: Path) -> None:
    """P2.6 P1: 窗口外 6 条 20bps 样本不得抬高基准；窗口内 5 条 2bps 样本下，当前 11bps 必须触发 CRITICAL。"""
    st, ing = _setup(tmp_path, "r6_bounded_spread")
    now = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)

    # 窗口外（2 小时前）：6 条 20 bps
    old_records = [
        {
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "spread", "timeframe": "1m",
            "event_time": now - timedelta(hours=2, minutes=i + 1),
            "available_time": now - timedelta(hours=2, minutes=i + 1),
            "received_time": now - timedelta(hours=2, minutes=i + 1) + timedelta(seconds=1),
            "availability_basis": "OBSERVED_LIVE", "data_version": "v1", "is_final": True,
            "bid_price": "99900", "ask_price": "100100", "spread": "200",
        }
        for i in range(6)
    ]
    # 窗口内（最近 10 分钟）：5 条 2 bps
    recent_records = [
        {
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "spread", "timeframe": "1m",
            "event_time": now - timedelta(minutes=i + 2),
            "available_time": now - timedelta(minutes=i + 2),
            "received_time": now - timedelta(minutes=i + 2) + timedelta(seconds=1),
            "availability_basis": "OBSERVED_LIVE", "data_version": "v1", "is_final": True,
            "bid_price": "99990", "ask_price": "100010", "spread": "20",
        }
        for i in range(5)
    ]
    # 当前：11 bps（超过 5 * 2 = 10 bps）
    current_record = {
        "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "spread", "timeframe": "1m",
        "event_time": now - timedelta(seconds=10),
        "available_time": now - timedelta(seconds=10),
        "received_time": now - timedelta(seconds=9),
        "availability_basis": "OBSERVED_LIVE", "data_version": "v1", "is_final": True,
        "bid_price": "99945", "ask_price": "100055", "spread": "110",
    }
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="spread", timeframe="1m",
        records=[*old_records, *recent_records, current_record],
    )

    mon = DataQualityMonitor(
        abnormal_spread_multiplier=Decimal("5"),
        spread_baseline_lookback_seconds=3600,
    )
    qs = DataQualityStore(tmp_path / "dq_r6.sqlite")
    rep = mon.evaluate_realtime_spread_from_store(
        st, exchange="binance", market_type="perp", symbol="BTCUSDT",
        now=now, last_heartbeat_time=now - timedelta(seconds=5),
        actor_role=ActorRole.STRATEGIST_AGENT, quality_store=qs,
    )
    assert rep.status == DataQualityStatus.UNHEALTHY
    assert any(a.anomaly_type == AnomalyType.ABNORMAL_SPREAD and a.severity.value == "CRITICAL" for a in rep.anomalies)
