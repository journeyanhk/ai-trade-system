"""PHASE 2.7 R2 专项验收测试（DSV-R2-03/08/10/13/14/18）。"""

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
from data.contracts import DataContractError
from data.datasets import (
    AssetUniverseEntry,
    AssetUniverseRegistry,
    DataQualification,
    DatasetLifecycleStatus,
    DatasetOriginType,
    DatasetSeriesSpec,
    DatasetService,
    DatasetVersionStore,
    HoldoutAccessAuditor,
    ReadOnlyResearchDataView,
)
from data.service import PlatformDataService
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


def _ingest_ohlcv(ing: MarketIngestionService, *, event_time: datetime, close: str, rx: datetime, market_type: str = "perp") -> None:
    ing.ingest_records(
        exchange="binance", market_type=market_type, symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": market_type, "symbol": "BTCUSDT",
            "data_type": "ohlcv", "timeframe": "1h", "event_time": event_time, "open_time": event_time,
            "close_time": event_time + timedelta(hours=1), "available_time": event_time + timedelta(hours=1),
            "received_time": rx, "availability_basis": "OBSERVED_LIVE", "data_version": "v1", "is_final": True,
            "open": Decimal("90000"), "high": Decimal("91000"), "low": Decimal("89000"),
            "close": Decimal(close), "volume": Decimal("10"),
        }],
    )


def test_dsv_r2_03_holdout_bound_universe_denied_and_audited(tmp_path: Path) -> None:
    """DSV-R2-03: 封存数据集绑定资产池后，普通研究主体请求资产池必须拒绝并写入 DENY 审计。"""
    st, ing, _, _, _, uni, aud, svc = _make_env(tmp_path, "r2_ho_uni")
    t0 = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t1 + timedelta(seconds=5))
    uni.register_version(
        asset_universe_version_id="uni_ho", universe_name="u", rule_version="r1",
        entries=[AssetUniverseEntry("binance", "perp", "BTCUSDT", "BN:P:BTCUSDT", t0 - timedelta(days=1), None, t0 - timedelta(days=1), "LISTED", "ELIGIBLE", "core", "fix", "r1")],
        created_at=t0, created_by="sys",
    )
    svc._freeze_internal(
        dataset_version_id="dsv_ho_u", dataset_name="ho", dataset_purpose="eval",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.SEALED_HOLDOUT,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=t1 + timedelta(minutes=5),
        data_cutoff=t1 + timedelta(minutes=5), window_start=t0, window_end=t1,
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
        source_identity="offline_fixture", algorithm_version="dataset_v2.7",
        assumption_version="default_v1", asset_universe_version_id="uni_ho", quality_report_ids=(),
        derived_series_keys=None, latency_model=None, parent_dataset_version_id=None, created_at=None,
    )
    pds = PlatformDataService(st, config_version_id="cfg_1", dataset_service=svc)
    ro = pds.create_dataset_research_view(actor_identity="hunter_1", actor_role=ActorRole.HUNTER_AGENT)
    with pytest.raises(SecurityViolationError):
        ro.query_bound_universe_as_of(dataset_version_id="dsv_ho_u", as_of_time=t0)
    denies = [e for e in aud.list_events(actor_role=ActorRole.SYSTEM_CORE) if e.decision == "DENY" and e.purpose == "query_bound_universe_as_of"]
    assert len(denies) == 1


def test_dsv_r2_13_14_origin_type_quality_isolation_and_service_read_failure(tmp_path: Path) -> None:
    """DSV-R2-13/14: 原生质量报告不得覆盖派生质量资格；删除报告后通过正式 DatasetService/只读视图读取失败。"""
    st, ing, agg, qs, vs, _, _, svc = _make_env(tmp_path, "r2_qr_srv")
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    for i in range(4):
        _ingest_ohlcv(ing, event_time=t0 + timedelta(hours=i), close="90100", rx=t0 + timedelta(hours=4, minutes=1), market_type="spot")
    agg.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=t0 + timedelta(hours=4, minutes=5),
        actor_role=ActorRole.SYSTEM_CORE,
    )
    mon = DataQualityMonitor()
    nat_rep = mon.evaluate_partition_from_store(
        st, exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t0 + timedelta(hours=4),
        decision_time=t0 + timedelta(hours=5), actor_role=ActorRole.STRATEGIST_AGENT, quality_store=qs,
    )
    cutoff = datetime.now(timezone.utc) + timedelta(seconds=5)
    svc.freeze_dataset(
        dataset_version_id="dsv_der_nat_qr", dataset_name="dn", dataset_purpose="p",
        data_qualification=DataQualification.EXPLORATORY_RESEARCH, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=4),
        series_specs=[
            DatasetSeriesSpec("binance", "spot", "BTCUSDT", "ohlcv", "1h"),
            DatasetSeriesSpec("binance", "spot", "BTCUSDT", "ohlcv", "4h", origin_type=DatasetOriginType.DERIVED_AGGREGATION, source_timeframe="1h", aggregation_algorithm_version=agg.algorithm_version),
        ],
        quality_report_ids=[nat_rep.report_id],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    _, mf = vs.load_verified_manifest("dsv_der_nat_qr")
    assert any(k.startswith("DERIVED_AGGREGATION|") for k in mf.unverified_series_keys)

    # 删除已绑定质量报告 -> 通过正式 ReadOnlyResearchDataView 查询必须失败
    qcon = sqlite3.connect(str(qs.db_path))
    qcon.execute("DELETE FROM quality_reports WHERE report_id = ?", [nat_rep.report_id])
    qcon.commit()
    qcon.close()
    ro = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="s", actor_role=ActorRole.STRATEGIST_AGENT)
    with pytest.raises(DataContractError, match="DSV-R1-17"):
        ro.query_dataset_as_of(dataset_version_id="dsv_der_nat_qr", decision_time=cutoff)


def test_dsv_r2_18_earliest_received_time_tie_break(tmp_path: Path) -> None:
    """DSV-R2-18: V1 冻结 08:00:20，新增更早 Observation 08:00:02 冻结 V2；V1 不变，V2 按更早观察优先返回。"""
    _, ing, _, _, _, _, _, svc = _make_env(tmp_path, "r2_obs_tb")
    t0 = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t_close + timedelta(seconds=20))
    spec = DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")
    svc.freeze_dataset(
        dataset_version_id="dsv_obs_v1", dataset_name="v1", dataset_purpose="p",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=t_close + timedelta(minutes=1),
        data_cutoff=t_close + timedelta(minutes=1), window_start=t0, window_end=t_close,
        series_specs=[spec], actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    # 同一事件、相同内容，新增更早 Observation 08:00:02
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t_close + timedelta(seconds=2))
    svc.freeze_dataset(
        dataset_version_id="dsv_obs_v2", dataset_name="v2", dataset_purpose="p",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=t_close + timedelta(minutes=1),
        data_cutoff=t_close + timedelta(minutes=1), window_start=t0, window_end=t_close,
        series_specs=[spec], actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    # V1 在 08:00:05 仍为空
    assert svc.query_dataset_as_of(dataset_version_id="dsv_obs_v1", decision_time=t_close + timedelta(seconds=5), actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s") == []
    # V2 在 08:00:05 可见，且在 08:00:30 优先选择更早 received_time=08:00:02
    v2_05 = svc.query_dataset_as_of(dataset_version_id="dsv_obs_v2", decision_time=t_close + timedelta(seconds=5), actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")
    v2_30 = svc.query_dataset_as_of(dataset_version_id="dsv_obs_v2", decision_time=t_close + timedelta(seconds=30), actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")
    assert len(v2_05) == 1 and v2_05[0]["received_time"] == t_close + timedelta(seconds=2)
    assert len(v2_30) == 1 and v2_30[0]["received_time"] == t_close + timedelta(seconds=2)
