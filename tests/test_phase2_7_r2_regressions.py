"""PHASE 2.7 R2 — TARGETED CLOSURE 前置失败回归测试（针对 12050dc 固定基线）。"""

from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole, DataZone, SecurityViolationError
from data.aggregation.engine import AggregationService
from data.aggregation.store import make_derived_series_key
from data.collectors.base import initialize_trusted_data_store
from data.collectors.ingestion import MarketIngestionService
from data.contracts import DataConflictError, DataContractError
from data.datasets import (
    AssetUniverseEntry,
    AssetUniverseRegistry,
    DataQualification,
    DatasetOriginType,
    DatasetSeriesSpec,
    DatasetService,
    DatasetVersionStore,
    HoldoutAccessAuditor,
)
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode
from data.validation import DataQualityMonitor, DataQualityStore


def _make_env(tmp_path: Path, name: str):
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    agg = AggregationService(st)
    qs = DataQualityStore(tmp_path / f"dq_{name}.sqlite")
    vs = DatasetVersionStore(tmp_path / f"dsv_{name}.sqlite")
    uni = AssetUniverseRegistry(tmp_path / f"uni_{name}.sqlite")
    aud = HoldoutAccessAuditor(tmp_path / f"audit_{name}.sqlite")
    svc = DatasetService(
        version_store=vs,
        market_store=st,
        derived_store=agg.derived_store,
        quality_store=qs,
        universe_registry=uni,
        holdout_auditor=aud,
    )
    return st, ing, agg, qs, vs, uni, aud, svc


def _ingest_ohlcv(ing: MarketIngestionService, *, event_time: datetime, close: str, rx: datetime, symbol: str = "BTCUSDT", market_type: str = "perp") -> None:
    ing.ingest_records(
        exchange="binance", market_type=market_type, symbol=symbol, data_type="ohlcv", timeframe="1h",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": market_type, "symbol": symbol,
            "data_type": "ohlcv", "timeframe": "1h", "event_time": event_time, "open_time": event_time,
            "close_time": event_time + timedelta(hours=1), "available_time": event_time + timedelta(hours=1),
            "received_time": rx, "availability_basis": "OBSERVED_LIVE", "data_version": "v1", "is_final": True,
            "open": Decimal("90000"), "high": Decimal("91000"), "low": Decimal("89000"),
            "close": Decimal(close), "volume": Decimal("10"),
        }],
    )


def test_dsv_r2_02_production_service_has_no_holdout_fixture_method(tmp_path: Path) -> None:
    """R2-P0-01: 生产 DatasetService 不得暴露 freeze_sealed_holdout_fixture_only 方法。"""
    _, _, _, _, _, _, _, svc = _make_env(tmp_path, "r2_no_fixture")
    assert not hasattr(svc, "freeze_sealed_holdout_fixture_only")


def test_dsv_r2_05_zone_mismatch_between_version_meta_and_manifest_rejected(tmp_path: Path) -> None:
    """R2-P0-01: dataset_versions.data_zone 与 Manifest.data_zone 冲突时必须拒绝加载。"""
    _, ing, _, _, vs, _, _, svc = _make_env(tmp_path, "r2_zone_mismatch")
    t0 = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t1 + timedelta(seconds=5))
    svc.freeze_dataset(
        dataset_version_id="dsv_zm", dataset_name="zm", dataset_purpose="p",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=t1 + timedelta(minutes=5),
        data_cutoff=t1 + timedelta(minutes=5), window_start=t0, window_end=t1,
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    con = sqlite3.connect(str(vs.db_path))
    con.execute("UPDATE dataset_versions SET data_zone = ? WHERE dataset_version_id = 'dsv_zm'", [DataZone.LIVE_OBSERVATION.value])
    con.commit()
    con.close()
    with pytest.raises(DataConflictError):
        vs.load_verified_manifest("dsv_zm")


def test_dsv_r2_07_derived_watermarks_detected_in_capture(tmp_path: Path) -> None:
    """R2-P0-02: _capture_source_watermarks 必须包含派生序列水位，禁止纯派生数据集水位为空。"""
    st, ing, agg, _, _, _, _, svc = _make_env(tmp_path, "r2_der_wm")
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    for i in range(4):
        _ingest_ohlcv(ing, event_time=t0 + timedelta(hours=i), close="90100", rx=t0 + timedelta(hours=4, minutes=1), market_type="spot")
    agg.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=t0 + timedelta(hours=4, minutes=5),
        actor_role=ActorRole.SYSTEM_CORE,
    )
    spec = DatasetSeriesSpec(
        "binance", "spot", "BTCUSDT", "ohlcv", "4h",
        origin_type=DatasetOriginType.DERIVED_AGGREGATION,
        source_timeframe="1h", aggregation_algorithm_version=agg.algorithm_version,
    )
    wm = svc._capture_source_watermarks([spec], {}, PITQueryMode.OBSERVED_AS_OF, DataZone.HISTORICAL_RESEARCH)
    assert len(wm) == 1


def test_dsv_r2_11_manual_quality_report_missing_provenance_rejected(tmp_path: Path) -> None:
    """R2-P0-03: 同交易所/标的/周期/窗口的手工报告缺少 query_mode/trusted_data_zone/effective_cutoff 时 VERIFIED_PIT 必须拒绝。"""
    _, ing, _, qs, _, _, _, svc = _make_env(tmp_path, "r2_qr_null")
    t0 = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t1 + timedelta(seconds=5))
    mon = DataQualityMonitor()
    manual_rep = mon.evaluate_series(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t1, records=[], evaluated_at=t1 + timedelta(minutes=2),
    )
    qs.record_report(manual_rep)
    with pytest.raises(DataContractError):
        svc.freeze_dataset(
            dataset_version_id="dsv_qr_null", dataset_name="q", dataset_purpose="p",
            data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
            query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=t1 + timedelta(minutes=5),
            data_cutoff=t1 + timedelta(minutes=5), window_start=t0, window_end=t1,
            series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
            quality_report_ids=[manual_rep.report_id],
            actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
        )


def test_dsv_r2_15_17_universe_cutoff_and_entry_tamper_detected(tmp_path: Path) -> None:
    """R2-P0-04: 冻结于 2025 的数据集不得被 2026 才知道的规则污染；直接篡改 entries 内容必须报错。"""
    _, ing, _, _, _, uni, _, svc = _make_env(tmp_path, "r2_uni")
    t_2024 = datetime(2024, 1, 1, tzinfo=timezone.utc)
    t_2025 = datetime(2025, 1, 1, tzinfo=timezone.utc)
    t_2026 = datetime(2026, 1, 1, tzinfo=timezone.utc)
    _ingest_ohlcv(ing, event_time=t_2024, close="90100", rx=t_2024 + timedelta(hours=1, seconds=5))
    uni.register_version(
        asset_universe_version_id="uni_r2", universe_name="u", rule_version="r1",
        entries=[
            AssetUniverseEntry("binance", "perp", "BTCUSDT", "BN:P:BTCUSDT", t_2024, None, t_2024, "LISTED", "ELIGIBLE", "ok", "fix", "r1"),
            AssetUniverseEntry("binance", "perp", "BTCUSDT", "BN:P:BTCUSDT", t_2024, None, t_2026, "LISTED", "INELIGIBLE", "retro_2026", "fix", "r2"),
        ],
        created_at=t_2026, created_by="sys",
    )
    svc.freeze_dataset(
        dataset_version_id="dsv_u_2025", dataset_name="u", dataset_purpose="p",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=t_2025, data_cutoff=t_2025,
        window_start=t_2024, window_end=t_2024 + timedelta(hours=1),
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        asset_universe_version_id="uni_r2",
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    # 2026 视角重开 2025 冻结数据集：知识截止仍不得超过 2025，BTCUSDT 必须仍为 ELIGIBLE
    res = svc.query_bound_universe_as_of(dataset_version_id="dsv_u_2025", as_of_time=datetime(2024, 6, 1, tzinfo=timezone.utc), decision_time=t_2026)
    assert [e.symbol for e in res] == ["BTCUSDT"]

    # 直接篡改 SQLite asset_universe_entries（不改表头 content_digest）必须抛 DataConflictError
    ucon = sqlite3.connect(str(uni.db_path))
    ucon.execute("UPDATE asset_universe_entries SET eligibility_status = 'INELIGIBLE' WHERE symbol = 'BTCUSDT' AND rule_version = 'r1'")
    ucon.commit()
    ucon.close()
    with pytest.raises(DataConflictError):
        svc.query_bound_universe_as_of(dataset_version_id="dsv_u_2025", as_of_time=datetime(2024, 6, 1, tzinfo=timezone.utc))
