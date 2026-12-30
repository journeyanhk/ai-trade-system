"""PHASE 2.5 / PHASE 2.6 FINAL TARGETED PATCH (R4) 前置失败回归测试。"""

from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from data.contracts import DataConflictError, DataContractError
from data.derivatives import (
    FundingCashflowCalculator,
    FundingPositionSnapshot,
    FundingSettlementEvent,
    SettlementPriceEvidence,
)
from data.validation import DataQualityMonitor, DataQualityStore


def test_r4_fail_01_cross_chain_same_content_blocks_price_rollback() -> None:
    """P2.5 FINAL-P0-03-A: unknown/e1/P3(10000) -> 8h/e3/P1(10000) -> late 8h/e3/P2(10100)。

    P3 -> P1 为跨链同经济内容下的价格修订回退，必须拒绝或保持 P3，绝不得把内部状态替换为 P1，
    也不能让随后到达的 P2 将现金流篡改为 -1.01。
    """
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    px_p1 = SettlementPriceEvidence.from_mark_price_record({
        "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "mark_price", "is_final": True,
        "mark_price": Decimal("10000"), "close_time": t0,
        "available_time": t0 + timedelta(seconds=2),
        "data_version": "v1", "revision_id": "mark:p1",
    })
    px_p2 = SettlementPriceEvidence.from_mark_price_record({
        "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "mark_price", "is_final": True,
        "mark_price": Decimal("10100"), "close_time": t0,
        "available_time": t0 + timedelta(seconds=6),
        "data_version": "v2", "revision_id": "mark:p2",
    })
    px_p3 = SettlementPriceEvidence.from_mark_price_record({
        "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "mark_price", "is_final": True,
        "mark_price": Decimal("10000"), "close_time": t0,
        "available_time": t0 + timedelta(seconds=10),
        "data_version": "v3", "revision_id": "mark:p3",
    })
    calc = FundingCashflowCalculator()
    pos = FundingPositionSnapshot(
        "pos_r4", t0 - timedelta(minutes=1), Decimal("1"), "LONG",
        exchange="binance", market_type="perp", symbol="BTCUSDT",
    )
    ev_u_e1_p3 = FundingSettlementEvent(
        "binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=12),
        "SETTLED", Decimal("0.0001"), None, None, None,
        "e_r4", "unknown:v1", "OBSERVED_LIVE", 1,
        economic_revision_num=1, price_evidence=px_p3,
    )
    ev_8h_e3_p1 = FundingSettlementEvent(
        "binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=15),
        "SETTLED", Decimal("0.0001"), None, None, None,
        "e_r4", "8h:v1", "OBSERVED_LIVE", 1,
        economic_revision_num=3, price_evidence=px_p1,
    )
    ev_8h_e3_p2 = FundingSettlementEvent(
        "binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=20),
        "SETTLED", Decimal("0.0001"), None, None, None,
        "e_r4", "8h:v1", "OBSERVED_LIVE", 1,
        economic_revision_num=3, price_evidence=px_p2,
    )

    r1, d1 = calc.apply_or_adjust(event=ev_u_e1_p3, position=pos)
    assert r1.funding_cashflow == Decimal("-1.00") and d1 == Decimal("-1.00")
    assert r1.price_revision_num == 3

    with pytest.raises(DataConflictError):
        calc.apply_or_adjust(event=ev_8h_e3_p1, position=pos)

    # 内部权威状态仍保持 unknown/e1/P3，因此随后迟到的 8h/e3/P2 同样因价格回退 v3->v2 被拒绝，现金流严守 -1.00
    with pytest.raises(DataConflictError):
        calc.apply_or_adjust(event=ev_8h_e3_p2, position=pos)
    assert calc.total_applied_cashflow() == Decimal("-1.00")


def test_r4_fail_02_mark_evidence_requires_data_type_and_is_final() -> None:
    """P2.5 FINAL-P0-03-B: 正式 Mark 价格证据必须显式要求 data_type='mark_price' 且 is_final=True。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    base = {
        "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "mark_price": Decimal("10000"), "close_time": t0, "available_time": t0,
        "data_version": "v1", "revision_id": "rev_m1",
    }
    # 缺失 data_type 必须拒绝
    with pytest.raises(DataContractError):
        SettlementPriceEvidence.from_mark_price_record({**base, "is_final": True})
    # 缺失 is_final 必须拒绝
    with pytest.raises(DataContractError):
        SettlementPriceEvidence.from_mark_price_record({**base, "data_type": "mark_price"})


def test_r4_fail_03_spread_anomaly_rejects_raw_absolute_spread_and_uses_bid_ask() -> None:
    """P2.6 P26-P1-01: 禁止将绝对价差 (ask-bid=20) 混入 bps 基准；仅从 bid/ask 或 spread_bps 计算。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    mon = DataQualityMonitor(abnormal_spread_multiplier=Decimal("5"))
    # bid=99990, ask=100010 -> abs spread = 20, rel spread = 2 bps
    samples_bid_ask = [
        {
            "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "event_time": t0 - timedelta(minutes=i + 1),
            "available_time": t0 - timedelta(minutes=i + 1),
            "received_time": t0 - timedelta(minutes=i + 1),
            "bid": Decimal("99990"), "ask": Decimal("100010"), "spread": Decimal("20"),
        }
        for i in range(5)
    ]
    # 10 bps == 5x of 2 bps -> 不触发
    assert mon.check_spread_anomaly(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        current_spread=Decimal("10"), current_time=t0,
        historical_samples=samples_bid_ask, decision_time=t0,
    ) is None
    # 11 bps > 5x of 2 bps -> 必须触发 CRITICAL（若把 20 当 bps，则阈值 100，11 不会触发！）
    anom = mon.check_spread_anomaly(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        current_spread=Decimal("11"), current_time=t0,
        historical_samples=samples_bid_ask, decision_time=t0,
    )
    assert anom is not None and anom.severity.value == "CRITICAL"

    # 仅有裸绝对 spread=20 且无 spread_bps 与 bid/ask -> 必须拒绝
    raw_only = [
        {
            "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "event_time": t0 - timedelta(minutes=i + 1),
            "available_time": t0 - timedelta(minutes=i + 1),
            "received_time": t0 - timedelta(minutes=i + 1),
            "spread": Decimal("20"),
        }
        for i in range(5)
    ]
    with pytest.raises(DataContractError):
        mon.check_spread_anomaly(
            exchange="binance", market_type="perp", symbol="BTCUSDT",
            current_spread=Decimal("11"), current_time=t0,
            historical_samples=raw_only, decision_time=t0,
        )


def test_r4_fail_04_get_report_rejects_empty_persisted_digest(tmp_path: Path) -> None:
    """P2.6 P26-P1-02: persisted report_content_digest 为空字符串时不得跳过校验。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    mon = DataQualityMonitor()
    qs = DataQualityStore(tmp_path / "dq_empty_dig.sqlite")
    rep = mon.evaluate_series(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t0 + timedelta(hours=1),
        records=[], evaluated_at=t0 + timedelta(hours=2),
    )
    qs.record_report(rep)
    con = sqlite3.connect(str(qs.db_path))
    try:
        con.execute("UPDATE quality_reports SET report_content_digest = '' WHERE report_id = ?", [rep.report_id])
        con.commit()
    finally:
        con.close()
    qs2 = DataQualityStore(tmp_path / "dq_empty_dig.sqlite")
    with pytest.raises(DataConflictError):
        qs2.get_report(rep.report_id)


def test_r4_fail_05_aa95535_legacy_schema_missing_threshold_policy_digest(tmp_path: Path) -> None:
    """P2.6 P26-P1-02: 等效 aa95535 旧 DDL 缺少 threshold_policy_digest 列时触发 MIGRATION_REQUIRED。"""
    db_path = tmp_path / "aa95535.sqlite"
    con = sqlite3.connect(str(db_path))
    try:
        con.executescript(
            """
            CREATE TABLE quality_reports (
                report_id TEXT PRIMARY KEY,
                exchange TEXT NOT NULL,
                report_content_digest TEXT NOT NULL DEFAULT '',
                query_mode TEXT,
                trusted_data_zone TEXT
            );
            CREATE TABLE quality_anomalies (
                report_id TEXT NOT NULL,
                anomaly_id TEXT NOT NULL,
                PRIMARY KEY (report_id, anomaly_id)
            );
            INSERT INTO quality_reports VALUES ('r1', 'binance', 'abc', 'OBSERVED_AS_OF', 'HISTORICAL_RESEARCH');
            """
        )
        con.commit()
    finally:
        con.close()
    with pytest.raises(DataContractError, match="MIGRATION_REQUIRED"):
        DataQualityStore(db_path)
