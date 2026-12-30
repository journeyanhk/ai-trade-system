"""PHASE 2.5 FINAL MICRO PATCH — 统一价格事件可比较性守卫前置失败回归测试。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole
from data.collectors.base import initialize_trusted_data_store
from data.collectors.ingestion import MarketIngestionService
from data.contracts import DataConflictError
from data.derivatives import FundingCashflowCalculator, FundingPositionSnapshot
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode


def _setup(tmp_path: Path, name: str) -> tuple[DuckDBParquetStore, MarketIngestionService]:
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return st, MarketIngestionService(st)


def _read_mark_parquet_row(pq_root: Path, basis: str) -> dict:
    files = [str(p) for p in pq_root.rglob("*.parquet") if "mark_price" in str(p)]
    con = duckdb.connect()
    try:
        rel = con.execute(
            "SELECT * FROM read_parquet(?) WHERE availability_basis = ? ORDER BY data_version_num DESC LIMIT 1",
            [files, basis],
        )
        cols = [d[0] for d in rel.description]
        row = rel.fetchone()
        assert row is not None, f"missing mark_price row for basis={basis}"
        return dict(zip(cols, row))
    finally:
        con.close()


def test_p25_unified_guard_blocks_cross_basis_mark_on_funding_upgrade(tmp_path: Path) -> None:
    """POST_HOC 下 Funding v1(0.0001)+OBSERVED Mark(10000) -> Funding v2(0.0002)+UNVERIFIED Mark(10100) 必须拒绝。"""
    st, ing = _setup(tmp_path, "guard_joint")
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)

    # Funding v1 (0.0001) -> v2 (0.0002)，同物理链 8h / OBSERVED_LIVE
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
        data_type="funding_rate", timeframe="8h",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "funding_rate", "timeframe": "8h", "event_time": t0, "available_time": t0,
            "received_time": t0 + timedelta(seconds=15), "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1", "is_final": True, "rate_kind": "SETTLED", "funding_rate": Decimal("0.0002"),
        }],
    )
    # Mark 来源 A: OBSERVED_LIVE v1 (10000)
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="mark_price", timeframe="snapshot",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "mark_price", "timeframe": "snapshot", "event_time": t0, "available_time": t0,
            "received_time": t0 + timedelta(seconds=6), "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1", "is_final": True, "mark_price": Decimal("10000"),
        }],
    )
    # Mark 来源 B: UNVERIFIED_FINAL_ONLY v1 (10100) — 自身哈希与身份完全合法
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="mark_price", timeframe="snapshot",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "mark_price", "timeframe": "snapshot", "event_time": t0, "available_time": t0,
            "received_time": t0 + timedelta(seconds=16), "availability_basis": "UNVERIFIED_FINAL_ONLY",
            "data_version": "v1", "is_final": True, "mark_price": Decimal("10100"),
        }],
    )

    f_v1 = st.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h",
        decision_time=t0 + timedelta(seconds=10), actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.OBSERVED_AS_OF,
    )[0]
    f_v2 = st.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h",
        decision_time=t0 + timedelta(seconds=20), actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.OBSERVED_AS_OF,
    )[0]
    m_obs = st.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="mark_price", timeframe="snapshot",
        decision_time=t0 + timedelta(seconds=10), actor_role=ActorRole.STRATEGIST_AGENT, query_mode=PITQueryMode.OBSERVED_AS_OF,
    )[0]
    m_unver = _read_mark_parquet_row(tmp_path / "pq_guard_joint", "UNVERIFIED_FINAL_ONLY")

    assert f_v1["data_version"] == "v1" and f_v2["data_version"] == "v2"
    assert m_obs["availability_basis"] == "OBSERVED_LIVE"
    assert m_unver["availability_basis"] == "UNVERIFIED_FINAL_ONLY"

    calc = FundingCashflowCalculator()
    pos = FundingPositionSnapshot("p_g", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")

    r1, d1 = calc.apply_verified_settlement(
        funding_record=f_v1,
        mark_price_record=m_obs,
        position=pos,
        calculation_mode="POST_HOC_RECONSTRUCTION",
        context_id="posthoc_guard",
    )
    assert r1.funding_cashflow == Decimal("-1.00") and d1 == Decimal("-1.00")

    # 联合分支：Funding v1->v2 升级不得绕过 price_event_key 可比较性检查
    with pytest.raises(DataConflictError, match="price_event_key|价格事件"):
        calc.apply_verified_settlement(
            funding_record=f_v2,
            mark_price_record=m_unver,
            position=pos,
            calculation_mode="POST_HOC_RECONSTRUCTION",
            context_id="posthoc_guard",
        )
    assert calc.total_applied_cashflow(calculation_mode="POST_HOC_RECONSTRUCTION", context_id="posthoc_guard") == Decimal("-1.00")

    # 同 Funding 修订号对照：同样被公共守卫拒绝
    with pytest.raises(DataConflictError, match="price_event_key|价格事件"):
        calc.apply_verified_settlement(
            funding_record=f_v1,
            mark_price_record=m_unver,
            position=pos,
            calculation_mode="POST_HOC_RECONSTRUCTION",
            context_id="posthoc_guard",
        )
    assert calc.total_applied_cashflow(calculation_mode="POST_HOC_RECONSTRUCTION", context_id="posthoc_guard") == Decimal("-1.00")
