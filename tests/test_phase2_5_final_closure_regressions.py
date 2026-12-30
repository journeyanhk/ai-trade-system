"""PHASE 2.5 第四轮独立增量审查（FINAL CLOSURE）真实前置失败回归测试。

本文件在修复前针对 13561a2 运行，真实复现未闭环的 P0/P1 缺陷。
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
from data.collectors.base import initialize_trusted_data_store
from data.collectors.binance import BinancePublicAdapter
from data.collectors.ingestion import MarketIngestionService
from data.contracts import DataContractError
from data.derivatives import (
    DerivativesBackfillService,
    FundingCashflowCalculator,
    FundingCostEligibility,
    FundingPositionSnapshot,
    FundingSettlementEvent,
    FundingSettlementEventFactory,
    OpenInterestRecord,
    resample_oi_state,
)
from data.historical.downloader import BackfillCheckpointStore
from data.storage.duckdb_store import DuckDBParquetStore


def _setup(tmp_path: Path, name: str) -> tuple[DuckDBParquetStore, MarketIngestionService]:
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return st, MarketIngestionService(st)


def test_final_fail_01_default_reference_kline_calls_server_time() -> None:
    """FINAL-P0-01: 默认构造的适配器调用 Mark 参考 K 线必须请求 /fapi/v1/time 校时。"""
    t_open = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t_close = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    ms = lambda d: int(d.timestamp() * 1000)
    time_calls = {"n": 0}

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/fapi/v1/time":
            time_calls["n"] += 1
            return httpx.Response(200, json={"serverTime": ms(t_close + timedelta(seconds=10))})
        if req.url.path == "/fapi/v1/markPriceKlines":
            return httpx.Response(200, json=[[ms(t_open), "90000", "90500", "89800", "90200", "0", ms(t_close) - 1]])
        return httpx.Response(404)

    ad = BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: t_close + timedelta(seconds=10))
    ad.fetch_mark_price_klines(symbol="BTCUSDT", timeframe="1h")
    assert time_calls["n"] >= 1


def test_final_fail_02_close_safety_window_seconds_enforced() -> None:
    """FINAL-P0-01: 过收盘但仍在 close_safety_window_seconds 内不得标记 is_final=True。"""
    t_open = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t_close = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    ms = lambda d: int(d.timestamp() * 1000)
    now = t_close + timedelta(seconds=1)  # within 2s safety window

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/fapi/v1/time":
            return httpx.Response(200, json={"serverTime": ms(now)})
        if req.url.path == "/fapi/v1/markPriceKlines":
            return httpx.Response(200, json=[[ms(t_open), "90000", "90500", "89800", "90200", "0", ms(t_close) - 1]])
        return httpx.Response(404)

    ad = BinancePublicAdapter(
        transport=httpx.MockTransport(handler),
        clock_fn=lambda: now,
        close_safety_window_seconds=2.0,
    )
    bars = ad.fetch_mark_price_klines(symbol="BTCUSDT", timeframe="1h")
    assert bars[0]["is_final"] is False


def test_final_fail_03_nonexistent_proof_id_rejected_on_ingest(tmp_path: Path) -> None:
    """FINAL-P0-02: 不存在于 funding_schedule_proofs 的伪造证明 ID 不得以 CONFIRMED 入库。"""
    st, ing = _setup(tmp_path, "ff03")
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    fake = {
        "source": "offline_fixture",
        "exchange": "binance",
        "market_type": "perp",
        "symbol": "BTCUSDT",
        "data_type": "funding_rate",
        "timeframe": "8h",
        "event_time": t0,
        "available_time": t0,
        "received_time": t0 + timedelta(seconds=5),
        "availability_basis": "OBSERVED_LIVE",
        "data_version": "v1",
        "is_final": True,
        "funding_rate": Decimal("0.0001"),
        "rate_kind": "SETTLED",
        "funding_interval_hours": 8,
        "funding_interval_status": "CONFIRMED",
        "interval_evidence_id": "nonexistent_fake_proof_id",
        "interval_evidence_type": "EXCHANGE_OFFICIAL_SCHEDULE",
        "interval_source": "binance_fapi_fundingInfo",
        "interval_verified_at": t0,
        "schedule_version_id": "fake_sv",
    }
    with pytest.raises(DataContractError):
        ing.ingest_records(
            exchange="binance", market_type="perp", symbol="BTCUSDT",
            data_type="funding_rate", timeframe="8h", records=[fake],
        )


def test_final_fail_04_unknown_to_8h_same_economic_event_no_conflict() -> None:
    """FINAL-P0-03-B: unknown/v1 与 8h/v1 同经济内容、不同物理 revision_id 不得误报冲突或重复扣费。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    calc = FundingCashflowCalculator()
    pos = FundingPositionSnapshot("p1", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
    ev_u = FundingSettlementEvent(
        "binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=5),
        "SETTLED", Decimal("0.0001"), Decimal("10000"), "mark_price", t0,
        "econ_001", "unknown:v1", "OBSERVED_LIVE", 1, "UNKNOWN",
    )
    ev_8h = FundingSettlementEvent(
        "binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=10),
        "SETTLED", Decimal("0.0001"), Decimal("10000"), "mark_price", t0,
        "econ_001", "8h:v1", "OBSERVED_LIVE", 1, "CONFIRMED",
    )
    _, d1 = calc.apply_or_adjust(event=ev_u, position=pos)
    _, d2 = calc.apply_or_adjust(event=ev_8h, position=pos)
    assert d1 == Decimal("-1") and d2 == Decimal("0")


def test_final_fail_05_stale_price_rejected_by_default_cashflow() -> None:
    """FINAL-P0-03-E: 默认调用 apply_or_adjust() 不得放行明显过期参考价格（2h 前）。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    calc = FundingCashflowCalculator()
    pos = FundingPositionSnapshot("p1", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
    ev = FundingSettlementEvent(
        "binance", "perp", "BTCUSDT", "LINEAR_USDT_PERP", t0, t0 + timedelta(seconds=5),
        "SETTLED", Decimal("0.0001"), Decimal("10000"), "mark_price", t0 - timedelta(hours=2),
        "econ_stale", "v1", "OBSERVED_LIVE", 1,
    )
    res, delta = calc.apply_or_adjust(event=ev, position=pos)
    assert res.calculation_status == FundingCostEligibility.STALE_REFERENCE_PRICE
    assert delta == Decimal("0")


def test_final_fail_06_invalid_data_version_must_not_fallback_to_v1() -> None:
    """FINAL-P0-03-C: 非法 data_version 字符串不得静默回退为 funding_revision_num=1。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    with pytest.raises(DataContractError):
        FundingSettlementEventFactory.from_settled_record(
            {
                "exchange": "binance",
                "market_type": "perp",
                "symbol": "BTCUSDT",
                "funding_time": t0,
                "available_time": t0,
                "rate_kind": "SETTLED",
                "funding_rate": Decimal("0.0001"),
                "data_version": "bogus_ver",
            }
        )


def test_final_fail_07_unfinalized_reference_kline_must_not_advance_checkpoint(tmp_path: Path) -> None:
    """FINAL-P0-04-A: 前两根完成、第三根未完成时，游标不得跳过第三根并标记 COMPLETED。"""
    t0 = datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    t2 = t1 + timedelta(hours=1)
    t3 = t2 + timedelta(hours=1)
    ms = lambda d: int(d.timestamp() * 1000)
    now = t2 + timedelta(minutes=30)  # t0->t1 & t1->t2 final; t2->t3 NOT final

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/fapi/v1/time":
            return httpx.Response(200, json={"serverTime": ms(now)})
        if req.url.path == "/fapi/v1/markPriceKlines":
            return httpx.Response(
                200,
                json=[
                    [ms(t0), "90000", "90100", "89900", "90050", "0", ms(t1) - 1],
                    [ms(t1), "90050", "90150", "89950", "90100", "0", ms(t2) - 1],
                    [ms(t2), "90100", "90200", "90000", "90150", "0", ms(t3) - 1],
                ],
            )
        return httpx.Response(404)

    st, ing = _setup(tmp_path, "ff07")
    cp = BackfillCheckpointStore(tmp_path / "cp.sqlite")
    ad = BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: now)
    svc = DerivativesBackfillService(adapter=ad, ingestion=ing, checkpoint_store=cp)
    job = svc.run_mark_kline_backfill(symbol="BTCUSDT", timeframe="1h", start_time=t0, end_time=t3, page_limit=10)
    assert job["status"] != "COMPLETED"
    assert job["cursor_time"] <= t2


def test_final_fail_08_all_out_of_range_short_page_must_not_complete(tmp_path: Path) -> None:
    """FINAL-P0-04-B: 全部位于区间外的短页响应不得冒充合法空页标记 COMPLETED。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t_end = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    ms = lambda d: int(d.timestamp() * 1000)

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/fapi/v1/fundingRate":
            # Returned row is strictly AFTER end_time (08:00)
            return httpx.Response(200, json=[{"symbol": "BTCUSDT", "fundingRate": "0.0001", "fundingTime": ms(t_end + timedelta(hours=8))}])
        return httpx.Response(404)

    st, ing = _setup(tmp_path, "ff08")
    cp = BackfillCheckpointStore(tmp_path / "cp.sqlite")
    ad = BinancePublicAdapter(transport=httpx.MockTransport(handler), clock_fn=lambda: t_end + timedelta(days=1))
    svc = DerivativesBackfillService(adapter=ad, ingestion=ing, checkpoint_store=cp)
    with pytest.raises(DataContractError):
        svc.run_funding_backfill(symbol="BTCUSDT", start_time=t0, end_time=t_end, page_limit=10)


def test_final_supp_08_service_layer_out_of_range_guard(tmp_path: Path) -> None:
    """FINAL-P0-04-B 补充：服务层直接拦截适配器返回的越界短页响应。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t_end = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)

    st, ing = _setup(tmp_path, "ff08_supp")
    cp = BackfillCheckpointStore(tmp_path / "cp.sqlite")
    ad = BinancePublicAdapter(transport=httpx.MockTransport(lambda req: httpx.Response(200, json=[])), clock_fn=lambda: t_end + timedelta(days=1))
    svc = DerivativesBackfillService(adapter=ad, ingestion=ing, checkpoint_store=cp)
    svc._fetch_page = lambda **kw: [  # type: ignore[method-assign]
        {
            "exchange": "binance",
            "market_type": "perp",
            "symbol": "BTCUSDT",
            "data_type": "funding_rate",
            "timeframe": "unknown",
            "event_time": t_end + timedelta(hours=8),
            "is_final": True,
        }
    ]
    with pytest.raises(DataContractError):
        svc.run_funding_backfill(symbol="BTCUSDT", start_time=t0, end_time=t_end, page_limit=10)


def test_final_fail_09_oi_late_old_v2_must_not_overwrite_v10() -> None:
    """FINAL-P1-02-B: 同一 event_time，v10 较早收到、v2 较晚重放时权威结果仍必须为 v10。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    r_v10 = OpenInterestRecord(
        source="binance_fapi", exchange="binance", symbol="BTCUSDT", period="5m",
        observed_time=t0, event_time=t0, available_time=t0, received_time=t0 + timedelta(seconds=2),
        availability_basis="OBSERVED_LIVE", open_interest="200", open_interest_unit="BASE", data_version="v10",
    )
    r_v2_late = OpenInterestRecord(
        source="binance_fapi", exchange="binance", symbol="BTCUSDT", period="5m",
        observed_time=t0, event_time=t0, available_time=t0, received_time=t0 + timedelta(seconds=30),
        availability_basis="OBSERVED_LIVE", open_interest="100", open_interest_unit="BASE", data_version="v2",
    )
    picked = resample_oi_state(
        [r_v10, r_v2_late],
        bucket_start=t0,
        bucket_end=t0 + timedelta(minutes=5),
        decision_time=t0 + timedelta(seconds=60),
        query_mode="OBSERVED_AS_OF",
    )
    assert picked is not None and picked.data_version == "v10" and Decimal(picked.open_interest) == Decimal("200")


def test_final_fail_10_legacy_3_field_exact_replay_triggers_migration_required(tmp_path: Path) -> None:
    """FINAL-P1-02-A: 旧版 3 字段 Funding 签名在精确同时间重放时也必须先触发 MIGRATION_REQUIRED。"""
    st, ing = _setup(tmp_path, "ff10")
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    row = {
        "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "funding_rate", "timeframe": "unknown", "event_time": t0, "available_time": t0,
        "received_time": t0 + timedelta(seconds=5), "availability_basis": "OBSERVED_LIVE",
        "data_version": "v1", "is_final": True, "funding_rate": Decimal("0.0001"),
        "rate_kind": "SETTLED", "funding_interval_status": "UNKNOWN",
    }
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="funding_rate", timeframe="unknown", records=[row],
    )
    con = sqlite3.connect(str(st.index_store.index_db_path))
    try:
        mk, old_json = con.execute("SELECT market_event_key, biz_sig_json FROM revision_index").fetchone()
        con.execute("UPDATE revision_index SET biz_sig_json = ? WHERE market_event_key = ?", [json.dumps(json.loads(old_json)[:3]), mk])
        con.commit()
    finally:
        con.close()

    with pytest.raises(DataContractError, match="MIGRATION_REQUIRED"):
        ing.ingest_records(
            exchange="binance", market_type="perp", symbol="BTCUSDT",
            data_type="funding_rate", timeframe="unknown", records=[row],
        )
