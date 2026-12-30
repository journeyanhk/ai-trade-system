"""PHASE 2.5 / PHASE 2.6 R4 正式端到端集成与验收测试。"""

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
from data.derivatives import (
    FundingCashflowCalculator,
    FundingCostEligibility,
    FundingPositionSnapshot,
    FundingSettlementEvent,
    FundingSettlementEventFactory,
    SettlementPriceEvidence,
)
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode
from data.validation import (
    AnomalyType,
    DataQualityMonitor,
    DataQualityStatus,
    DataQualityStore,
)


def _setup(tmp_path: Path, name: str) -> tuple[DuckDBParquetStore, MarketIngestionService]:
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return st, MarketIngestionService(st)


def test_r4_acc_01_formal_e2e_funding_and_mark_ingestion_to_cashflow(tmp_path: Path) -> None:
    """正式端到端: Funding & Mark 契约 -> Ingestion -> SQLite/Parquet -> PIT -> Evidence -> Factory -> Cashflow。"""
    st, ing = _setup(tmp_path, "r4_e2e")
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    t_funding_rx = t0 + timedelta(seconds=5)
    t_mark_v1_rx = t0 + timedelta(seconds=8)
    t_mark_v2_rx = t0 + timedelta(seconds=20)

    # 1. Ingestion 正式写入 Funding v1 (SETTLED) 与 Mark v1 (10000) -> v2 (10100)
    funding_rec = {
        "source": "offline_fixture",
        "exchange": "binance",
        "market_type": "perp",
        "symbol": "BTCUSDT",
        "data_type": "funding_rate",
        "timeframe": "8h",
        "event_time": t0,
        "available_time": t0,
        "received_time": t_funding_rx,
        "availability_basis": "OBSERVED_LIVE",
        "data_version": "v1",
        "is_final": True,
        "rate_kind": "SETTLED",
        "funding_rate": Decimal("0.0001"),
    }
    mark_base = {
        "source": "offline_fixture",
        "exchange": "binance",
        "market_type": "perp",
        "symbol": "BTCUSDT",
        "data_type": "mark_price",
        "timeframe": "snapshot",
        "event_time": t0,
        "available_time": t0,
        "availability_basis": "OBSERVED_LIVE",
        "data_version": "v1",
        "is_final": True,
    }
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="funding_rate", timeframe="8h", records=[funding_rec],
    )
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="mark_price", timeframe="snapshot",
        records=[{**mark_base, "mark_price": Decimal("10000"), "received_time": t_mark_v1_rx}],
    )
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="mark_price", timeframe="snapshot",
        records=[{**mark_base, "mark_price": Decimal("10100"), "received_time": t_mark_v2_rx}],
    )

    # 2. 正式 PIT 读取
    f_rows = st.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="funding_rate", timeframe="8h",
        decision_time=t_mark_v2_rx + timedelta(seconds=5),
        actor_role=ActorRole.STRATEGIST_AGENT,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
    )
    m_v1_rows = st.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="mark_price", timeframe="snapshot",
        decision_time=t_mark_v1_rx + timedelta(seconds=1),
        actor_role=ActorRole.STRATEGIST_AGENT,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
    )
    m_v2_rows = st.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="mark_price", timeframe="snapshot",
        decision_time=t_mark_v2_rx + timedelta(seconds=1),
        actor_role=ActorRole.STRATEGIST_AGENT,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
    )
    assert len(f_rows) == 1 and len(m_v1_rows) == 1 and len(m_v2_rows) == 1

    # 3. 正式证据构造与费用计算
    px_v1 = SettlementPriceEvidence.from_mark_price_record(m_v1_rows[0])
    px_v2 = SettlementPriceEvidence.from_mark_price_record(m_v2_rows[0])
    assert px_v1.price_revision_num == 1 and px_v2.price_revision_num == 2

    ev_v1 = FundingSettlementEventFactory.from_settled_record(f_rows[0], price_evidence=px_v1)
    ev_v2 = FundingSettlementEventFactory.from_settled_record(f_rows[0], price_evidence=px_v2)

    pos = FundingPositionSnapshot(
        "pos_e2e", t0 - timedelta(minutes=1), Decimal("1"), "LONG",
        exchange="binance", market_type="perp", symbol="BTCUSDT",
    )
    calc = FundingCashflowCalculator()
    r1, d1 = calc.apply_or_adjust(event=ev_v1, position=pos)
    r2, d2 = calc.apply_or_adjust(event=ev_v2, position=pos)
    assert r1.calculation_status == FundingCostEligibility.COMPUTABLE
    assert r1.funding_cashflow == Decimal("-1.00") and d1 == Decimal("-1.00")
    assert r2.funding_cashflow == Decimal("-1.01") and d2 == Decimal("-0.01")

    # 旧价格重放不得回退
    r_old, d_old = calc.apply_or_adjust(event=ev_v1, position=pos)
    assert r_old.funding_cashflow == Decimal("-1.01") and d_old == Decimal("0")

    # 4. 负向守卫：未完成 Mark、外部 physical_chain_id 覆盖、不可信价格来源、缺失价格证据
    with pytest.raises(DataContractError):
        SettlementPriceEvidence.from_mark_price_record({**m_v1_rows[0], "is_final": False})
    with pytest.raises(DataContractError):
        FundingSettlementEventFactory.from_settled_record(f_rows[0], physical_chain_id="forged:chain")
    ev_no_px = FundingSettlementEvent(
        "binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t_funding_rx,
        "SETTLED", Decimal("0.0001"), None, None, None, "e_nopx", "8h:v1", "OBSERVED_LIVE", 1,
    )
    assert calc.calculate_single(event=ev_no_px, position=pos).calculation_status == FundingCostEligibility.MISSING_REFERENCE_PRICE
    ev_bad_src = FundingSettlementEvent(
        "binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t_funding_rx,
        "SETTLED", Decimal("0.0001"), Decimal("10000"), "random_untrusted_src", t0, "e_bad", "8h:v1", "OBSERVED_LIVE", 1,
    )
    assert calc.calculate_single(event=ev_bad_src, position=pos).calculation_status == FundingCostEligibility.UNTRUSTED_REFERENCE_PRICE_SOURCE


def test_r4_acc_02_evaluate_realtime_snapshot_persists_and_reopens(tmp_path: Path) -> None:
    """P26-P1-01/02: evaluate_realtime_snapshot() 组合新鲜度(60s)/心跳(120s)/价差(5x)，持久化并重开校验。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    mon = DataQualityMonitor(abnormal_spread_multiplier=Decimal("5"))
    qs = DataQualityStore(tmp_path / "dq_rt.sqlite")
    samples = [
        {
            "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "event_time": t0 - timedelta(minutes=i + 1),
            "available_time": t0 - timedelta(minutes=i + 1),
            "received_time": t0 - timedelta(minutes=i + 1),
            "bid": Decimal("99990"), "ask": Decimal("100010"), "spread": Decimal("20"),
        }
        for i in range(5)
    ]

    ok_rep = mon.evaluate_realtime_snapshot(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        last_event_time=t0 - timedelta(seconds=30),
        last_heartbeat_time=t0 - timedelta(seconds=60),
        current_spread_bps=Decimal("10"),
        historical_samples=samples, now=t0, quality_store=qs,
    )
    assert ok_rep.status == DataQualityStatus.HEALTHY
    assert ok_rep.threshold_policy_digest == mon.threshold_policy_digest()

    bad_rep = mon.evaluate_realtime_snapshot(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        last_event_time=t0 - timedelta(seconds=65),
        last_heartbeat_time=t0 - timedelta(seconds=125),
        current_spread_bps=Decimal("11"),
        historical_samples=samples, now=t0 + timedelta(seconds=1), quality_store=qs,
    )
    assert bad_rep.status == DataQualityStatus.UNHEALTHY
    assert bad_rep.critical_count == 3
    anom_types = {a.anomaly_type for a in bad_rep.anomalies}
    assert anom_types == {
        AnomalyType.STALE_MARKET_DATA,
        AnomalyType.HEARTBEAT_TIMEOUT,
        AnomalyType.ABNORMAL_SPREAD,
    }

    qs2 = DataQualityStore(tmp_path / "dq_rt.sqlite")
    loaded = qs2.get_report(bad_rep.report_id)
    assert loaded is not None
    assert loaded.threshold_policy_digest == mon.threshold_policy_digest()
    assert loaded.report_content_digest == bad_rep.report_content_digest
    assert len(loaded.anomalies) == 3


def test_r4_acc_03_duplicate_occurrences_and_permission_denial_zero_rows(tmp_path: Path) -> None:
    """P26-P1-02: v1 A/A/A 持久化 2 条独立重复异常；权限拒绝后 quality_reports 与 quality_anomalies 均为空。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    mon = DataQualityMonitor()
    qs = DataQualityStore(tmp_path / "dq_dup.sqlite")
    rec = {
        "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "ohlcv", "timeframe": "1h", "event_time": t0,
        "close_time": t0 + timedelta(hours=1), "available_time": t0 + timedelta(hours=1),
        "received_time": t0 + timedelta(hours=1, seconds=2),
        "data_version": "v1", "content_hash": "hash_same",
        "open": Decimal("100"), "high": Decimal("105"), "low": Decimal("99"),
        "close": Decimal("102"), "volume": Decimal("10"),
    }
    rep = mon.evaluate_series(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t0 + timedelta(hours=1),
        records=[rec, rec, rec], evaluated_at=t0 + timedelta(hours=2),
    )
    assert rep.duplicate_count == 2
    qs.record_report(rep)
    qs2 = DataQualityStore(tmp_path / "dq_dup.sqlite")
    loaded = qs2.get_report(rep.report_id)
    assert loaded is not None and loaded.duplicate_count == 2
    dup_anoms = [a for a in loaded.anomalies if a.anomaly_type == AnomalyType.DUPLICATE_EVENT]
    assert len(dup_anoms) == 2

    # 权限拒绝（未注册受信任数据区域绑定）不得向任一表写入任何记录
    st, _ = _setup(tmp_path, "r4_perm")
    qs_perm = DataQualityStore(tmp_path / "dq_perm.sqlite")
    with pytest.raises(SecurityViolationError):
        mon.evaluate_partition_from_store(
            st, exchange="binance", market_type="perp", symbol="UNREGISTEREDUSDT",
            data_type="ohlcv", timeframe="1h",
            window_start=t0, window_end=t0 + timedelta(hours=1),
            decision_time=t0 + timedelta(hours=2),
            actor_role=ActorRole.HUNTER_AGENT,
            quality_store=qs_perm,
        )
    con = sqlite3.connect(str(qs_perm.db_path))
    try:
        assert con.execute("SELECT COUNT(*) FROM quality_reports").fetchone()[0] == 0
        assert con.execute("SELECT COUNT(*) FROM quality_anomalies").fetchone()[0] == 0
    finally:
        con.close()
