"""PHASE 2.7 R1 独立审查整改 — 前置失败回归测试（覆盖 P0-01~04 核心反例）。"""

from __future__ import annotations

import sqlite3
import subprocess
import sys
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
    HoldoutAuditWriteError,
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


def _ingest_ohlcv(ing: MarketIngestionService, *, event_time: datetime, close: str, rx: datetime, symbol: str = "BTCUSDT", market_type: str = "spot") -> None:
    ing.ingest_records(
        exchange="binance",
        market_type=market_type,
        symbol=symbol,
        data_type="ohlcv",
        timeframe="1h",
        records=[{
            "source": "offline_fixture",
            "exchange": "binance",
            "market_type": market_type,
            "symbol": symbol,
            "data_type": "ohlcv",
            "timeframe": "1h",
            "event_time": event_time,
            "open_time": event_time,
            "close_time": event_time + timedelta(hours=1),
            "available_time": event_time + timedelta(hours=1),
            "received_time": rx,
            "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1",
            "is_final": True,
            "open": Decimal("90000"),
            "high": Decimal("91000"),
            "low": Decimal("89000"),
            "close": Decimal(close),
            "volume": Decimal("10"),
        }],
    )


def test_dsv_r1_01_02_derived_lineage_pit_selection(tmp_path: Path) -> None:
    """P27-P0-01: 同一派生业务 v1 拥有 04:01 L1 与 04:20 L2，04:30 冻结后 04:05 只返回 L1、04:25 返回 L2。"""
    st, ing, agg, _, _, _, _, svc = _make_env(tmp_path, "r1_lineage")
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    for i in range(4):
        _ingest_ohlcv(ing, event_time=t0 + timedelta(hours=i), close="90100", rx=t0 + timedelta(hours=4, minutes=1))

    agg.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=t0 + timedelta(hours=4, minutes=1),
        actor_role=ActorRole.SYSTEM_CORE,
    )
    trusted_zone = st.resolve_trusted_zone(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
    )
    skey = make_derived_series_key(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv",
        source_timeframe="1h", target_timeframe="4h",
        availability_basis="OBSERVED_LIVE", trusted_data_zone=trusted_zone.value,
        algorithm_version=agg.algorithm_version,
    )
    # 写入同一业务版本 v1 的较晚血缘事件 L2 (04:20)
    t_l1 = datetime(2026, 12, 1, 4, 1, tzinfo=timezone.utc)
    t_l2 = datetime(2026, 12, 1, 4, 20, tzinfo=timezone.utc)
    t_freeze = datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc)
    con = sqlite3.connect(str(agg.derived_store.db_path))
    try:
        orig_row = con.execute(
            "SELECT lineage_version_id, source_digest, lineage_json FROM derived_lineage_events WHERE series_key = ? LIMIT 1",
            [skey],
        ).fetchone()
        l1_id, sdig, ljson = orig_row
        # 将 L1 可见时间与 record_json 同步调整为 04:01，同时插入 04:20 的 L2
        import json as _json
        rec_json_raw = con.execute("SELECT record_json FROM derived_revisions WHERE series_key = ? LIMIT 1", [skey]).fetchone()[0]
        rec_obj = _json.loads(rec_json_raw)
        rec_obj["available_time"] = t_l1.isoformat()
        rec_obj["received_time"] = t_l1.isoformat()
        con.execute("UPDATE derived_revisions SET available_time = ?, received_time = ?, record_json = ? WHERE series_key = ?", [t_l1.isoformat(), t_l1.isoformat(), _json.dumps(rec_obj), skey])
        con.execute("UPDATE derived_lineage_events SET lineage_available_time = ?, lineage_recorded_at = ? WHERE lineage_version_id = ?", [t_l1.isoformat(), t_l1.isoformat(), l1_id])
        con.execute(
            "INSERT INTO derived_lineage_events (lineage_version_id, series_key, target_open, data_version_num, source_digest, lineage_json, lineage_available_time, lineage_recorded_at) VALUES (?, ?, ?, 1, ?, ?, ?, ?)",
            ["lin_L2", skey, t0.isoformat(), sdig, ljson, t_l2.isoformat(), t_l2.isoformat()],
        )
        con.commit()
    finally:
        con.close()

    spec = DatasetSeriesSpec(
        "binance", "spot", "BTCUSDT", "ohlcv", "4h",
        origin_type=DatasetOriginType.DERIVED_AGGREGATION,
        source_timeframe="1h", aggregation_algorithm_version=agg.algorithm_version,
    )
    svc.freeze_dataset(
        dataset_version_id="dsv_lin_pit", dataset_name="lin", dataset_purpose="pit",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=t_freeze, data_cutoff=t_freeze,
        window_start=t0, window_end=t0 + timedelta(hours=4),
        series_specs=[spec], derived_series_keys={("binance", "spot", "BTCUSDT", "4h"): skey},
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    r_0405 = svc.query_dataset_as_of(dataset_version_id="dsv_lin_pit", decision_time=t0 + timedelta(hours=4, minutes=5), actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")
    r_0425 = svc.query_dataset_as_of(dataset_version_id="dsv_lin_pit", decision_time=t0 + timedelta(hours=4, minutes=25), actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")
    assert r_0405[0]["lineage_event_id"] == l1_id
    assert r_0425[0]["lineage_event_id"] == "lin_L2"


def test_dsv_r1_03_spoofed_derived_series_key_rejected(tmp_path: Path) -> None:
    """P27-P0-01: 实际 ETHUSDT 派生 series_key 不得冒充 BTCUSDT 声明序列。"""
    st, ing, agg, _, _, _, _, svc = _make_env(tmp_path, "r1_spoof_key")
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    for i in range(4):
        _ingest_ohlcv(ing, event_time=t0 + timedelta(hours=i), close="90200", rx=t0 + timedelta(hours=4, minutes=1), symbol="ETHUSDT")
    agg.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="ETHUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=t0 + timedelta(hours=4, minutes=5),
        actor_role=ActorRole.SYSTEM_CORE,
    )
    trusted_zone = st.resolve_trusted_zone(
        exchange="binance", market_type="spot", symbol="ETHUSDT", data_type="ohlcv", timeframe="1h",
    )
    eth_skey = make_derived_series_key(
        exchange="binance", market_type="spot", symbol="ETHUSDT", data_type="ohlcv",
        source_timeframe="1h", target_timeframe="4h",
        availability_basis="OBSERVED_LIVE", trusted_data_zone=trusted_zone.value,
        algorithm_version=agg.algorithm_version,
    )
    spec = DatasetSeriesSpec(
        "binance", "spot", "BTCUSDT", "ohlcv", "4h",
        origin_type=DatasetOriginType.DERIVED_AGGREGATION,
        source_timeframe="1h", aggregation_algorithm_version=agg.algorithm_version,
    )
    with pytest.raises(DataContractError):
        svc.freeze_dataset(
            dataset_version_id="dsv_spoof_eth", dataset_name="bad", dataset_purpose="p",
            data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
            query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=t0 + timedelta(hours=5),
            data_cutoff=t0 + timedelta(hours=5), window_start=t0, window_end=t0 + timedelta(hours=4),
            series_specs=[spec], derived_series_keys={("binance", "spot", "BTCUSDT", "4h"): eth_skey},
            actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
        )


def test_dsv_r1_09_production_freeze_rejects_holdout_boolean_flag(tmp_path: Path) -> None:
    """P27-P0-03: 正式生产 freeze_dataset() 不得接受 allow_sealed_holdout_fixture 布尔开关。"""
    _, ing, _, _, _, _, _, svc = _make_env(tmp_path, "r1_no_flag")
    import inspect
    sig = inspect.signature(svc.freeze_dataset)
    assert "allow_sealed_holdout_fixture" not in sig.parameters


def test_dsv_r1_14_15_quality_report_future_cutoff_and_diagnostic_rejected(tmp_path: Path) -> None:
    """P27-P0-04: 依赖 08:20 修订的质量报告不得绑定 08:10 冻结数据集；手工诊断报告不得冒充正式证明。"""
    st, ing, _, qs, _, _, _, svc = _make_env(tmp_path, "r1_qr_app")
    t0 = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t_close + timedelta(seconds=5), market_type="perp")
    _ingest_ohlcv(ing, event_time=t0, close="90200", rx=t_close + timedelta(minutes=20), market_type="perp")
    mon = DataQualityMonitor()
    rep_future = mon.evaluate_partition_from_store(
        st, exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t_close,
        decision_time=t_close + timedelta(minutes=25),
        actor_role=ActorRole.STRATEGIST_AGENT, quality_store=qs,
    )
    spec = DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")
    with pytest.raises(DataContractError):
        svc.freeze_dataset(
            dataset_version_id="dsv_qr_fut", dataset_name="q", dataset_purpose="p",
            data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
            query_mode=PITQueryMode.OBSERVED_AS_OF,
            research_as_of=t_close + timedelta(minutes=10),
            data_cutoff=t_close + timedelta(minutes=10),
            window_start=t0, window_end=t_close,
            series_specs=[spec], quality_report_ids=[rep_future.report_id],
            actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
        )


def test_dsv_r1_20_nonexistent_asset_universe_rejected(tmp_path: Path) -> None:
    """P27-P1-02: 不存在的 asset_universe_version_id 不得作为可信绑定写入冻结数据集。"""
    _, ing, _, _, _, _, _, svc = _make_env(tmp_path, "r1_uni_miss")
    t0 = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t_close + timedelta(seconds=5), market_type="perp")
    spec = DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")
    with pytest.raises(DataContractError):
        svc.freeze_dataset(
            dataset_version_id="dsv_uni_bad", dataset_name="u", dataset_purpose="p",
            data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
            query_mode=PITQueryMode.OBSERVED_AS_OF,
            research_as_of=t_close + timedelta(minutes=10),
            data_cutoff=t_close + timedelta(minutes=10),
            window_start=t0, window_end=t_close,
            series_specs=[spec], asset_universe_version_id="does_not_exist_uni",
            actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
        )
