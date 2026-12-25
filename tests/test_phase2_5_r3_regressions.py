"""PHASE 2.5 第三轮独立增量审查（R3）真实前置失败回归测试。

本文件在修复前运行，用于真实复现 ec5da2b 中尚未贯通的 P0/P1 缺陷。
"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import httpx
import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole
from data.collectors.base import ExchangeRateLimitError, initialize_trusted_data_store
from data.collectors.binance import BinancePublicAdapter
from data.collectors.ingestion import MarketIngestionService
from data.collectors.rate_limiter import SharedWeightRateLimiter, SharedRateLimitExceededError
from data.contracts import DataConflictError, DataContractError, validate_market_row
from data.derivatives import (
    DerivativesBackfillService,
    FundingCashflowCalculator,
    FundingCostEligibility,
    FundingPositionSnapshot,
    FundingSettlementEvent,
)
from data.historical.downloader import BackfillCheckpointStore
from data.storage.duckdb_store import DuckDBParquetStore


def _setup(tmp_path: Path, name: str) -> tuple[DuckDBParquetStore, MarketIngestionService]:
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return st, MarketIngestionService(st)


def test_r3_fail_01_same_job_id_different_symbol_must_reject(tmp_path: Path) -> None:
    """R3-P0-05-A: 恢复已有 BTC 任务 ID 时传入 ETH 必须拒绝。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=8)
    ms = lambda d: int(d.timestamp() * 1000)

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/fapi/v1/fundingRate":
            sym = req.url.params.get("symbol", "BTCUSDT")
            return httpx.Response(200, json=[{"symbol": sym, "fundingRate": "0.0001", "fundingTime": ms(t0)}])
        return httpx.Response(404)

    st, ing = _setup(tmp_path, "r3_f01")
    cp = BackfillCheckpointStore(tmp_path / "cp.sqlite")
    ad = BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: t1 + timedelta(hours=1))
    svc = DerivativesBackfillService(adapter=ad, ingestion=ing, checkpoint_store=cp)

    job = svc.run_funding_backfill(symbol="BTCUSDT", start_time=t0, end_time=t1, page_limit=10)
    with pytest.raises((DataContractError, ValueError)):
        svc.run_funding_backfill(symbol="ETHUSDT", start_time=t0, end_time=t1, page_limit=10, job_id=job["job_id"])


def test_r3_fail_02_end_time_boundary_half_open(tmp_path: Path) -> None:
    """R3-P0-05-B: [start_time, end_time) 半开区间，恰好位于 end_time 的 08:00 结算不得写入。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t_end = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    ms = lambda d: int(d.timestamp() * 1000)

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/fapi/v1/fundingRate":
            return httpx.Response(
                200,
                json=[
                    {"symbol": "BTCUSDT", "fundingRate": "0.0001", "fundingTime": ms(t0)},
                    {"symbol": "BTCUSDT", "fundingRate": "0.0002", "fundingTime": ms(t_end)},
                ],
            )
        return httpx.Response(404)

    st, ing = _setup(tmp_path, "r3_f02")
    cp = BackfillCheckpointStore(tmp_path / "cp.sqlite")
    ad = BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: t_end + timedelta(hours=1))
    svc = DerivativesBackfillService(adapter=ad, ingestion=ing, checkpoint_store=cp)

    job = svc.run_funding_backfill(symbol="BTCUSDT", start_time=t0, end_time=t_end, page_limit=10)
    assert job["rows_written"] == 1


def test_r3_fail_03_page_limit_exceeding_adapter_cap_no_early_complete(tmp_path: Path) -> None:
    """R3-P0-05-C: page_limit=2000，适配器上限 1000 返回满 1000 条时不得提前 COMPLETED。"""
    t0 = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
    ms = lambda d: int(d.timestamp() * 1000)
    page_calls = {"n": 0}

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/fapi/v1/fundingRate":
            page_calls["n"] += 1
            lim = int(req.url.params.get("limit", "100"))
            start_ms = int(req.url.params.get("startTime", str(ms(t0))))
            if page_calls["n"] == 1:
                rows = [
                    {
                        "symbol": "BTCUSDT",
                        "fundingRate": "0.0001",
                        "fundingTime": start_ms + i * 1000,
                    }
                    for i in range(lim)
                ]
                return httpx.Response(200, json=rows)
            return httpx.Response(
                200,
                json=[{"symbol": "BTCUSDT", "fundingRate": "0.0002", "fundingTime": start_ms + 1000}],
            )
        return httpx.Response(404)

    st, ing = _setup(tmp_path, "r3_f03")
    cp = BackfillCheckpointStore(tmp_path / "cp.sqlite")
    ad = BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: t0 + timedelta(days=365))
    svc = DerivativesBackfillService(adapter=ad, ingestion=ing, checkpoint_store=cp)

    job = svc.run_funding_backfill(
        symbol="BTCUSDT",
        start_time=t0,
        end_time=t0 + timedelta(hours=2),
        page_limit=2000,
        max_pages=10,
    )
    assert page_calls["n"] >= 2
    assert job["rows_written"] == 1001


def test_r3_fail_04_http_418_triggers_global_ip_cooldown_blocking_other_adapter() -> None:
    """R3-P1-01-A/B/C/D: 真实 Mock HTTP 418 后，另一共享 limiter 的适配器零新增请求。"""
    t0 = [datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)]
    lim = SharedWeightRateLimiter(clock_fn=lambda: t0[0])
    calls = {"perp": 0, "spot": 0}

    def perp_handler(req: httpx.Request) -> httpx.Response:
        calls["perp"] += 1
        return httpx.Response(418, headers={"Retry-After": "120"}, json={"code": -1003, "msg": "IP banned"})

    def spot_handler(req: httpx.Request) -> httpx.Response:
        calls["spot"] += 1
        return httpx.Response(200, json=[])

    ad_perp = BinancePublicAdapter(
        transport=httpx.MockTransport(perp_handler),
        clock_fn=lambda: t0[0],
        rate_limiter=lim,
    )
    ad_spot = BinancePublicAdapter(
        transport=httpx.MockTransport(spot_handler),
        clock_fn=lambda: t0[0],
        rate_limiter=lim,
    )
    with pytest.raises(ExchangeRateLimitError):
        ad_perp.fetch_funding_rate_history(symbol="BTCUSDT")
    assert calls["perp"] == 1

    # Spot adapter must be blocked BEFORE issuing any HTTP request
    with pytest.raises(ExchangeRateLimitError):
        ad_spot.fetch_ohlcv(symbol="BTCUSDT", market_type="spot", timeframe="1h")
    assert calls["spot"] == 0


def test_r3_fail_05_rate_limiter_acquire_blocks_on_global_cooldown() -> None:
    """R3-P1-01-B: __ip_global__ 冷却存在时 acquire() 必须拒绝放行。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    lim = SharedWeightRateLimiter(clock_fn=lambda: t0)
    lim.set_cooldown(t0 + timedelta(seconds=60), scope="perp:fapi", ip_global=True)
    with pytest.raises(SharedRateLimitExceededError):
        lim.acquire(1, scope="spot:api")


def test_r3_fail_06_missing_position_identity_rejected_in_formal_cashflow() -> None:
    """R3-P0-03-A: exchange/market_type/symbol 全为 None 的通配符持仓不得返回 COMPUTABLE。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    calc = FundingCashflowCalculator()
    ev = FundingSettlementEvent(
        exchange="binance",
        market_type="perp",
        symbol="BTCUSDT",
        contract_type="LINEAR_USDT_PERP",
        settlement_time=t0,
        information_available_time=t0 + timedelta(seconds=5),
        rate_kind="SETTLED",
        settled_funding_rate=Decimal("0.0001"),
        settlement_reference_price=Decimal("10000"),
        settlement_price_source="mark_price",
        settlement_price_time=t0,
        funding_event_identity="e_wild",
        funding_revision_id="e_wild:v1",
        availability_basis="OBSERVED_LIVE",
    )
    wildcard_pos = FundingPositionSnapshot("p_wild", t0 - timedelta(minutes=1), Decimal("1"), "LONG")
    res = calc.calculate_single(event=ev, position=wildcard_pos)
    assert res.calculation_status != FundingCostEligibility.COMPUTABLE


def test_r3_fail_07_same_timestamp_order_independent_qualification() -> None:
    """R3-P0-03-E: 同刻相同数量但不同 boundary_order_verified 的快照换序必须得到相同结果。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    ev = FundingSettlementEvent(
        exchange="binance",
        market_type="perp",
        symbol="BTCUSDT",
        contract_type="LINEAR_USDT_PERP",
        settlement_time=t0,
        information_available_time=t0 + timedelta(seconds=5),
        rate_kind="SETTLED",
        settled_funding_rate=Decimal("0.0001"),
        settlement_reference_price=Decimal("10000"),
        settlement_price_source="mark_price",
        settlement_price_time=t0,
        funding_event_identity="e_ord",
        funding_revision_id="e_ord:v1",
        availability_basis="OBSERVED_LIVE",
    )
    pos_a = FundingPositionSnapshot(
        "pa", t0, Decimal("1"), "LONG", boundary_order_verified=True,
        exchange="binance", market_type="perp", symbol="BTCUSDT",
    )
    pos_b = FundingPositionSnapshot(
        "pb", t0, Decimal("1"), "LONG", boundary_order_verified=False,
        exchange="binance", market_type="perp", symbol="BTCUSDT",
    )
    c1, c2 = FundingCashflowCalculator(), FundingCashflowCalculator()
    try:
        r1 = c1.calculate_series(events=[ev], position_snapshots=[pos_a, pos_b])[0][0].calculation_status
    except DataConflictError:
        r1 = "CONFLICT"
    try:
        r2 = c2.calculate_series(events=[ev], position_snapshots=[pos_b, pos_a])[0][0].calculation_status
    except DataConflictError:
        r2 = "CONFLICT"
    assert r1 == r2


def test_r3_fail_08_non_utc_aligned_reference_kline_bucket_rejected() -> None:
    """R3-P0-04-B: 1h 参考 K 线 07:15 -> 08:15 非标准 UTC 桶必须拒绝。"""
    t_open = datetime(2026, 12, 1, 7, 15, tzinfo=timezone.utc)
    t_close = datetime(2026, 12, 1, 8, 15, tzinfo=timezone.utc)
    with pytest.raises(DataContractError):
        validate_market_row(
            "mark_price",
            {
                "source": "binance_perp_rest",
                "exchange": "binance",
                "market_type": "perp",
                "symbol": "BTCUSDT",
                "data_type": "mark_price",
                "timeframe": "1h",
                "event_time": t_open,
                "open_time": t_open,
                "close_time": t_close,
                "available_time": t_close,
                "received_time": t_close + timedelta(seconds=2),
                "availability_basis": "UNVERIFIED_FINAL_ONLY",
                "data_version": "v1",
                "is_final": True,
                "mark_price": Decimal("90200"),
                "open": Decimal("90000"),
                "high": Decimal("90500"),
                "low": Decimal("89800"),
                "close": Decimal("90200"),
            },
        )


def test_r3_fail_09_legacy_3_field_signature_in_sqlite_must_not_silently_overwrite(tmp_path: Path) -> None:
    """R3-P0-02-E: 真实旧版 3 字段 Funding 签名在 SQLite revision_index 中触发 MIGRATION_REQUIRED 保护。"""
    st, ing = _setup(tmp_path, "r3_f09")
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    row = {
        "source": "offline_fixture",
        "exchange": "binance",
        "market_type": "perp",
        "symbol": "BTCUSDT",
        "data_type": "funding_rate",
        "timeframe": "unknown",
        "event_time": t0,
        "available_time": t0,
        "received_time": t0 + timedelta(seconds=5),
        "availability_basis": "OBSERVED_LIVE",
        "data_version": "v1",
        "is_final": True,
        "funding_rate": Decimal("0.0001"),
        "rate_kind": "SETTLED",
        "funding_interval_status": "UNKNOWN",
    }
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="funding_rate", timeframe="unknown", records=[row],
    )
    # Downgrade revision_index.biz_sig_json to authentic 336faa5 3-field legacy tuple
    con = sqlite3.connect(str(st.index_store.index_db_path))
    try:
        r = con.execute("SELECT market_event_key, biz_sig_json FROM revision_index").fetchone()
        assert r is not None
        mk, old_json = r
        legacy_sig = json.loads(old_json)[:3]
        assert len(legacy_sig) == 3
        con.execute("UPDATE revision_index SET biz_sig_json = ? WHERE market_event_key = ?", [json.dumps(legacy_sig), mk])
        con.commit()
    finally:
        con.close()

    # Re-ingest same economic event with a newer observation timestamp & new metadata
    row2 = {**row, "received_time": t0 + timedelta(seconds=15), "next_funding_time": t0 + timedelta(hours=8)}
    with pytest.raises(DataContractError, match="MIGRATION_REQUIRED"):
        ing.ingest_records(
            exchange="binance", market_type="perp", symbol="BTCUSDT",
            data_type="funding_rate", timeframe="unknown", records=[row2],
        )
