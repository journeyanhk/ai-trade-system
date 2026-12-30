"""PHASE 2.5 第五轮独立源码审查（R5）前置失败回归测试。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole
from data.collectors.base import initialize_trusted_data_store
from data.contracts import DataContractError
from data.derivatives import (
    FundingCashflowCalculator,
    FundingPositionSnapshot,
    FundingSettlementEvent,
)
from data.storage.duckdb_store import DuckDBParquetStore


def _setup_store(tmp_path: Path, name: str) -> DuckDBParquetStore:
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return st


def test_r5_fail_01_spoofed_event_id_cannot_double_charge() -> None:
    """FINAL-P0-03-A: 同一真实经济事件传入两个不同外部 funding_event_identity 不得累计两次。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    calc = FundingCashflowCalculator()
    pos = FundingPositionSnapshot("p1", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
    ev1 = FundingSettlementEvent(
        "binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=5),
        "SETTLED", Decimal("0.0001"), Decimal("10000"), "mark_price", t0,
        "SPOOFED_ID_A", "v1", "OBSERVED_LIVE", 1,
    )
    ev2 = FundingSettlementEvent(
        "binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=5),
        "SETTLED", Decimal("0.0001"), Decimal("10000"), "mark_price", t0,
        "SPOOFED_ID_B", "v1", "OBSERVED_LIVE", 1,
    )
    _, d1 = calc.apply_or_adjust(event=ev1, position=pos)
    _, d2 = calc.apply_or_adjust(event=ev2, position=pos)
    assert d1 == Decimal("-1") and d2 == Decimal("0")
    assert calc.total_applied_cashflow() == Decimal("-1")


def test_r5_fail_02_record_funding_proof_rejects_mismatched_id(tmp_path: Path) -> None:
    """FINAL-P0-02-A: record_funding_schedule_proof() 必须重算并拒绝不匹配的外部证明 ID。"""
    st = _setup_store(tmp_path, "r5_f02")
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    with pytest.raises(DataContractError):
        st.index_store.record_funding_schedule_proof(
            interval_evidence_id="ev_fake_arbitrary_id",
            exchange="binance",
            symbol="BTCUSDT",
            interval_hours=8,
            source="binance_fapi_fundingInfo",
            evidence_type="EXCHANGE_OFFICIAL_SCHEDULE",
            effective_from=t0,
            effective_to=None,
            verified_at=t0,
            schedule_version_id="sv1",
        )


def test_r5_fail_03_max_price_age_none_rejected_on_nonzero_position() -> None:
    """FINAL-P0-03-E: 正式非零持仓调用禁止传入 max_price_age_seconds=None 关闭时效保护。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    calc = FundingCashflowCalculator()
    pos = FundingPositionSnapshot("p1", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
    ev = FundingSettlementEvent(
        "binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=5),
        "SETTLED", Decimal("0.0001"), Decimal("10000"), "mark_price", t0,
        "e_none", "v1", "OBSERVED_LIVE", 1,
    )
    with pytest.raises(DataContractError):
        calc.calculate_single(event=ev, position=pos, max_price_age_seconds=None)
