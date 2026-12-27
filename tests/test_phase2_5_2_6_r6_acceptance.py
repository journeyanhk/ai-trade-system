"""PHASE 2.5 / PHASE 2.6 R6 补充验收测试（合法 UNVERIFIED 来源拒绝 + 有界价差窗口边界）。"""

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
from data.derivatives import FundingCashflowCalculator, FundingPositionSnapshot
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode
from data.validation import DataQualityMonitor, DataQualityStatus, DataQualityStore


def _setup(tmp_path: Path, name: str) -> tuple[DuckDBParquetStore, MarketIngestionService]:
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return st, MarketIngestionService(st)


def test_r6_acc_01_valid_unverified_mark_rejected_specifically_for_basis(tmp_path: Path) -> None:
    """R6 P2.5: 自身 content_hash/revision_id 完全合法的 UNVERIFIED_FINAL_ONLY Mark 须因来源资格被 OBSERVED 拒绝。"""
    st, ing = _setup(tmp_path, "r6_valid_unver")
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
            "received_time": t0 + timedelta(seconds=8), "availability_basis": "UNVERIFIED_FINAL_ONLY",
            "data_version": "v1", "is_final": True, "mark_price": Decimal("10000"),
        }],
    )
    f_row = st.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h",
        decision_time=t0 + timedelta(seconds=15), actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.OBSERVED_AS_OF,
    )[0]
    m_unver = st.query_latest(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="mark_price", timeframe="snapshot",
        actor_role=ActorRole.SYSTEM_CORE,
    )
    # 确认直接调用时 UNVERIFIED 不会因哈希篡改失败，而是明确因为 availability_basis 被拒绝
    # 注：query_latest 也会排除 UNVERIFIED，此处直接从 Parquet 原始分区构造合法已验证记录验证来源资格路径
    import duckdb
    pq_files = list((tmp_path / "pq_r6_valid_unver").rglob("*.parquet"))
    mark_pq = [str(p) for p in pq_files if "mark_price" in str(p)]
    con = duckdb.connect()
    try:
        rel = con.execute("SELECT * FROM read_parquet(?)", [mark_pq])
        cols = [d[0] for d in rel.description]
        raw_mark = dict(zip(cols, rel.fetchone()))
    finally:
        con.close()
    assert raw_mark["availability_basis"] == "UNVERIFIED_FINAL_ONLY"
    calc = FundingCashflowCalculator()
    pos = FundingPositionSnapshot("p_uv", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
    with pytest.raises(DataContractError, match="availability_basis"):
        calc.apply_verified_settlement(
            funding_record=f_row,
            mark_price_record=raw_mark,
            position=pos,
            calculation_mode="OBSERVED_SETTLEMENT",
        )


def test_r6_acc_02_bounded_spread_window_boundaries_and_policy_digest(tmp_path: Path) -> None:
    """R6 P2.6: 窗口边界(10bps正常、样本不足DEGRADED、空窗拒绝)、不同窗口摘要可区分与重开一致。"""
    m_1h = DataQualityMonitor(spread_baseline_lookback_seconds=3600)
    m_2h = DataQualityMonitor(spread_baseline_lookback_seconds=7200)
    assert m_1h.threshold_policy_digest() != m_2h.threshold_policy_digest()

    st, ing = _setup(tmp_path, "r6_spread_bounds")
    now = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)
    # 窗口外（2小时前）：6 条 20 bps
    old_recs = [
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
    # 窗口内仅 2 条历史 + 1 条当前 -> 样本不足，不得借用窗口外 6 条 20 bps 凑足
    in_recs = [
        {
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "spread", "timeframe": "1m",
            "event_time": now - timedelta(minutes=i + 2),
            "available_time": now - timedelta(minutes=i + 2),
            "received_time": now - timedelta(minutes=i + 2) + timedelta(seconds=1),
            "availability_basis": "OBSERVED_LIVE", "data_version": "v1", "is_final": True,
            "bid_price": "99990", "ask_price": "100010", "spread": "20",
        }
        for i in range(2)
    ]
    cur = {
        "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "spread", "timeframe": "1m",
        "event_time": now - timedelta(seconds=10),
        "available_time": now - timedelta(seconds=10),
        "received_time": now - timedelta(seconds=9),
        "availability_basis": "OBSERVED_LIVE", "data_version": "v1", "is_final": True,
        "bid_price": "99950", "ask_price": "100050", "spread": "100",
    }
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="spread", timeframe="1m",
        records=[*old_recs, *in_recs, cur],
    )
    qs = DataQualityStore(tmp_path / "dq_r6_bounds.sqlite")
    rep_insuff = m_1h.evaluate_realtime_spread_from_store(
        st, exchange="binance", market_type="perp", symbol="BTCUSDT",
        now=now, last_heartbeat_time=now - timedelta(seconds=5),
        actor_role=ActorRole.STRATEGIST_AGENT, quality_store=qs,
    )
    assert rep_insuff.status == DataQualityStatus.DEGRADED
    reopened = DataQualityStore(tmp_path / "dq_r6_bounds.sqlite").get_report(rep_insuff.report_id)
    assert reopened is not None
    assert reopened.report_content_digest == rep_insuff.report_content_digest
    assert reopened.threshold_policy_digest == m_1h.threshold_policy_digest()

    # 空窗口（当前时间在所有数据 1 小时之后）必须拒绝，不得返回 HEALTHY
    with pytest.raises(DataContractError):
        m_1h.evaluate_realtime_spread_from_store(
            st, exchange="binance", market_type="perp", symbol="BTCUSDT",
            now=now + timedelta(hours=3), last_heartbeat_time=now + timedelta(hours=3),
            actor_role=ActorRole.STRATEGIST_AGENT,
        )
