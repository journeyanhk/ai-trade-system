"""PHASE 2.5 FINAL-P0-03 剩余正式费用入口前置失败回归测试。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from data.contracts import DataConflictError
from data.derivatives import (
    FundingCashflowCalculator,
    FundingCostEligibility,
    FundingPositionSnapshot,
    FundingSettlementEvent,
    FundingSettlementEventFactory,
    SettlementPriceEvidence,
)


def test_p25_wire_01_factory_sets_explicit_physical_chain_id() -> None:
    """正式 rev_<hash> 不含冒号，from_settled_record 必须显式生成 physical_chain_id。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    rec = {
        "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "timeframe": "8h", "funding_time": t0, "available_time": t0,
        "received_time": t0 + timedelta(seconds=5), "rate_kind": "SETTLED",
        "funding_rate": Decimal("0.0001"), "availability_basis": "OBSERVED_LIVE",
        "data_version": "v1", "revision_id": "rev_abc123def456",
    }
    ev = FundingSettlementEventFactory.from_settled_record(rec)
    assert ev.physical_chain_id is not None and ev.physical_chain_id != ""
    assert "8h" in ev.physical_chain_id


def test_p25_wire_02_future_price_visibility_blocks_early_accounting() -> None:
    """价格信息 08:00:30 才收到时，08:00:10 不得提前计算费用。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    px = SettlementPriceEvidence.from_mark_price_record({
        "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "mark_price", "is_final": True,
        "mark_price": Decimal("10000"), "close_time": t0,
        "available_time": t0 + timedelta(seconds=30), "received_time": t0 + timedelta(seconds=30),
        "data_version": "v1", "revision_id": "mark:v1",
    })
    ev = FundingSettlementEvent(
        "binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=5),
        "SETTLED", Decimal("0.0001"), None, None, None,
        "e1", "8h:v1", "OBSERVED_LIVE", 1, price_evidence=px,
    )
    pos = FundingPositionSnapshot("p1", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
    calc = FundingCashflowCalculator()
    res = calc.calculate_single(event=ev, position=pos, accounting_recorded_time=t0 + timedelta(seconds=10))
    assert res.calculation_status == FundingCostEligibility.INVALID_TIMING


def test_p25_wire_03_funding_v2_must_not_revert_price_v2_to_v1() -> None:
    """已采用 Funding v1 + Price v2 后，新输入 Funding v2 + Price v1 必须拒绝/冲突，不得让价格回退。"""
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
    ev_f1_p2 = FundingSettlementEvent(
        "binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=12),
        "SETTLED", Decimal("0.0001"), None, None, None, "e1", "8h:v1", "OBSERVED_LIVE", 1, price_evidence=px_v2,
    )
    ev_f2_p1 = FundingSettlementEvent(
        "binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=20),
        "SETTLED", Decimal("0.0002"), None, None, None, "e1", "8h:v2", "OBSERVED_LIVE", 2, price_evidence=px_v1,
    )
    calc.apply_or_adjust(event=ev_f1_p2, position=pos)
    with pytest.raises(DataConflictError):
        calc.apply_or_adjust(event=ev_f2_p1, position=pos)
