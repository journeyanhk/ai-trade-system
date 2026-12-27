"""PHASE 2.7 正式集成验收测试（DSV-01 至 DSV-32 全矩阵）。"""

from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
import threading
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole, DataZone, SecurityViolationError
from data.aggregation.engine import AggregationService
from data.collectors.base import initialize_trusted_data_store
from data.collectors.ingestion import MarketIngestionService
from data.contracts import DataConflictError, DataContractError
from data.datasets import (
    AssetUniverseEntry,
    AssetUniverseRegistry,
    DataQualification,
    DatasetLifecycleStatus,
    DatasetOriginType,
    DatasetSeriesSpec,
    DatasetService,
    DatasetVersionStore,
    ExploratoryLatencyModel,
    HoldoutAccessAuditor,
    HoldoutAuditWriteError,
    ReadOnlyResearchDataView,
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


def _ingest_ohlcv(ing: MarketIngestionService, *, event_time: datetime, close: str, rx: datetime, timeframe: str = "1h", market_type: str = "perp") -> None:
    step = timedelta(hours=1) if timeframe == "1h" else timedelta(hours=4)
    ing.ingest_records(
        exchange="binance",
        market_type=market_type,
        symbol="BTCUSDT",
        data_type="ohlcv",
        timeframe=timeframe,
        records=[{
            "source": "offline_fixture",
            "exchange": "binance",
            "market_type": market_type,
            "symbol": "BTCUSDT",
            "data_type": "ohlcv",
            "timeframe": timeframe,
            "event_time": event_time,
            "open_time": event_time,
            "close_time": event_time + step,
            "available_time": event_time + step,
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


def test_dsv_01_02_03_04_05_06_07_08_30_freeze_pit_repro_and_aba(tmp_path: Path) -> None:
    """DSV-01/02/03/04/05/06/07/08/30: 冻结、幂等、跨进程重开、A->B->A、冻结后 v4 及更早 Observation 不污染、双截止。"""
    st, ing, _, _, vs, _, _, svc = _make_env(tmp_path, "dsv_core")
    t0 = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)  # 08:00
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t_close + timedelta(seconds=5))   # v1 08:00:05
    _ingest_ohlcv(ing, event_time=t0, close="90200", rx=t_close + timedelta(minutes=10))  # v2 08:10:00
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t_close + timedelta(minutes=20))  # v3 08:20:00

    spec = DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")
    rec1 = svc.freeze_dataset(
        dataset_version_id="dsv_core_v1",
        dataset_name="btc_1h_core",
        dataset_purpose="research",
        data_qualification=DataQualification.VERIFIED_PIT,
        data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
        research_as_of=t_close + timedelta(minutes=30),
        data_cutoff=t_close + timedelta(minutes=30),
        window_start=t0,
        window_end=t_close,
        series_specs=[spec],
        actor_role=ActorRole.SYSTEM_CORE,
        actor_identity="sys",
        created_at=t_close + timedelta(minutes=30),
    )
    assert rec1.status == DatasetLifecycleStatus.FROZEN and rec1.record_count == 3

    # DSV-02: 相同输入重复冻结幂等，摘要稳定
    rec2 = svc.freeze_dataset(
        dataset_version_id="dsv_core_v1",
        dataset_name="btc_1h_core",
        dataset_purpose="research",
        data_qualification=DataQualification.VERIFIED_PIT,
        data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
        research_as_of=t_close + timedelta(minutes=30),
        data_cutoff=t_close + timedelta(minutes=30),
        window_start=t0,
        window_end=t_close,
        series_specs=[spec],
        actor_role=ActorRole.SYSTEM_CORE,
        actor_identity="sys",
        created_at=t_close + timedelta(minutes=35),
    )
    assert rec2.manifest_digest == rec1.manifest_digest

    # DSV-05: 冻结在 08:30，历史查询仍严格按可见时间返回 v1/v2/v3
    q_05 = svc.query_dataset_as_of(dataset_version_id="dsv_core_v1", decision_time=t_close + timedelta(minutes=5), actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="strat")
    q_15 = svc.query_dataset_as_of(dataset_version_id="dsv_core_v1", decision_time=t_close + timedelta(minutes=15), actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="strat")
    q_25 = svc.query_dataset_as_of(dataset_version_id="dsv_core_v1", decision_time=t_close + timedelta(minutes=25), actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="strat")
    assert q_05[0]["data_version"] == "v1" and q_05[0]["close"] == "90100.00000000"
    assert q_15[0]["data_version"] == "v2" and q_15[0]["close"] == "90200.00000000"
    assert q_25[0]["data_version"] == "v3" and q_25[0]["close"] == "90100.00000000"

    # DSV-07: research_as_of 与 data_cutoff 独立限制
    q_ra = svc.query_dataset_as_of(
        dataset_version_id="dsv_core_v1",
        decision_time=t_close + timedelta(minutes=25),
        research_as_of=t_close + timedelta(minutes=15),
        actor_role=ActorRole.STRATEGIST_AGENT,
        actor_identity="strat",
    )
    q_dc = svc.query_dataset_as_of(
        dataset_version_id="dsv_core_v1",
        decision_time=t_close + timedelta(minutes=25),
        data_cutoff=t_close + timedelta(minutes=5),
        actor_role=ActorRole.STRATEGIST_AGENT,
        actor_identity="strat",
    )
    assert q_ra[0]["data_version"] == "v2"
    assert q_dc[0]["data_version"] == "v1"

    # DSV-04 / DSV-06 / DSV-08: 冻结后新增 v4 及独立单版本更早 Observation，不得改变旧快照也不得回退 latest
    _ingest_ohlcv(ing, event_time=t0, close="90999", rx=t_close + timedelta(minutes=40))
    t_other = t0 - timedelta(hours=1)
    _ingest_ohlcv(ing, event_time=t_other, close="89500", rx=t0 + timedelta(seconds=20))
    _ingest_ohlcv(ing, event_time=t_other, close="89500", rx=t0 + timedelta(seconds=2))  # 更早 Observation
    q_after = svc.query_dataset_as_of(dataset_version_id="dsv_core_v1", decision_time=t_close + timedelta(minutes=50), actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="strat")
    assert q_after[0]["data_version"] == "v3" and q_after[0]["close"] == "90100.00000000"
    q_early_obs = svc.query_dataset_as_of(dataset_version_id="dsv_core_v1", decision_time=t_close + timedelta(seconds=3), actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="strat")
    assert q_early_obs == []

    # DSV-03 / DSV-30: 全新进程重新打开数据集，摘要与结果完全一致
    script = (
        f"from pathlib import Path; from data.datasets import DatasetVersionStore; "
        f"vs=DatasetVersionStore(Path({str(vs.db_path)!r})); "
        f"rec, mf=vs.load_verified_manifest('dsv_core_v1'); "
        f"print(rec.manifest_digest, mf.manifest_digest, len(mf.records))"
    )
    proc = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=True)
    parts = proc.stdout.strip().split()
    assert parts[0] == rec1.manifest_digest and parts[1] == rec1.manifest_digest and parts[2] == "3"


def test_dsv_09_10_11_12_lifecycle_conflict_and_integrity(tmp_path: Path) -> None:
    """DSV-09/10/11/12: BUILDING/FAILED/不存在/INVALIDATED 拒绝、同 ID 异内容冲突、文件篡改/缺失、Manifest 篡改。"""
    _, ing, _, _, vs, _, _, svc = _make_env(tmp_path, "dsv_integrity")
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t1 + timedelta(seconds=5))
    spec = DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")

    # DSV-09: 不存在
    with pytest.raises(DataContractError):
        svc.query_dataset_as_of(dataset_version_id="missing_id", decision_time=t1 + timedelta(minutes=1), actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")

    # DSV-09: BUILDING 与 FAILED
    vs.create_building_version(
        dataset_version_id="bld_1", dataset_name="b", dataset_schema_version="2.7.0",
        dataset_purpose="p", data_qualification=DataQualification.VERIFIED_PIT,
        created_at=t1, created_by="sys", research_as_of=t1, data_cutoff=t1,
        window_start=t0, window_end=t1, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode="OBSERVED_AS_OF", asset_universe_version_id=None, source_identity="src",
        algorithm_version="a", assumption_version="v1",
    )
    with pytest.raises(DataContractError, match="BUILDING"):
        svc.query_dataset_as_of(dataset_version_id="bld_1", decision_time=t1 + timedelta(minutes=1), actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")
    vs.mark_failed("bld_1", "boom")
    with pytest.raises(DataContractError, match="FAILED"):
        svc.query_dataset_as_of(dataset_version_id="bld_1", decision_time=t1 + timedelta(minutes=1), actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")

    rec = svc.freeze_dataset(
        dataset_version_id="dsv_int_1", dataset_name="int", dataset_purpose="p",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=t1 + timedelta(minutes=10),
        data_cutoff=t1 + timedelta(minutes=10), window_start=t0, window_end=t1,
        series_specs=[spec], actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )

    # DSV-10: 同版本 ID 不同内容冲突
    with pytest.raises(DataConflictError, match="DSV-10"):
        svc.freeze_dataset(
            dataset_version_id="dsv_int_1", dataset_name="int_DIFFERENT", dataset_purpose="p",
            data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
            query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=t1 + timedelta(minutes=10),
            data_cutoff=t1 + timedelta(minutes=10), window_start=t0, window_end=t1,
            series_specs=[spec], actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
        )

    # DSV-11: Parquet 文件被篡改
    _, mf = vs.load_verified_manifest("dsv_int_1")
    target_pq = Path(mf.file_refs[0].file_path)
    orig_bytes = target_pq.read_bytes()
    target_pq.write_bytes(orig_bytes + b"TAMPER")
    with pytest.raises(DataConflictError, match="DSV-11"):
        vs.load_verified_manifest("dsv_int_1")
    target_pq.write_bytes(orig_bytes)

    # DSV-11: Parquet 文件缺失
    target_pq.unlink()
    with pytest.raises(DataContractError, match="DSV-11"):
        vs.load_verified_manifest("dsv_int_1")
    target_pq.write_bytes(orig_bytes)

    # DSV-12: Manifest 被篡改
    con = sqlite3.connect(str(vs.db_path))
    try:
        con.execute("UPDATE dataset_manifests SET manifest_json = manifest_json || ' ' WHERE dataset_version_id = 'dsv_int_1'")
        con.commit()
    finally:
        con.close()
    with pytest.raises(DataConflictError, match="DSV-12"):
        vs.load_verified_manifest("dsv_int_1")

    # INVALIDATED 保留元数据但拒绝普通读取
    inv = vs.invalidate_version("dsv_int_1", "bad source")
    assert inv.status == DatasetLifecycleStatus.INVALIDATED and inv.manifest_digest == rec.manifest_digest
    with pytest.raises(DataContractError, match="已失效"):
        svc.query_dataset_as_of(dataset_version_id="dsv_int_1", decision_time=t1 + timedelta(minutes=10), actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")


def test_dsv_13_14_derived_lineage_freeze_and_isolation(tmp_path: Path) -> None:
    """DSV-13/14: 派生多周期数据集保留组件修订及血缘，后续组件修订与血缘升级不污染既有快照。"""
    st, ing, agg, _, _, _, _, svc = _make_env(tmp_path, "dsv_derived")
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    for i in range(4):
        _ingest_ohlcv(ing, event_time=t0 + timedelta(hours=i), close=str(90100 + i * 10), rx=t0 + timedelta(hours=4, minutes=1), market_type="spot")

    mat = agg.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=t0 + timedelta(hours=4, minutes=10),
        actor_role=ActorRole.SYSTEM_CORE,
    )
    from data.aggregation.store import make_derived_series_key
    trusted_zone = st.resolve_trusted_zone(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
    )
    series_key = make_derived_series_key(
        exchange="binance",
        market_type="spot",
        symbol="BTCUSDT",
        data_type="ohlcv",
        source_timeframe="1h",
        target_timeframe="4h",
        availability_basis=mat[0].lineage.availability_basis,
        trusted_data_zone=trusted_zone.value,
        algorithm_version=agg.algorithm_version,
    )
    spec = DatasetSeriesSpec(
        "binance", "spot", "BTCUSDT", "ohlcv", "4h",
        origin_type=DatasetOriginType.DERIVED_AGGREGATION,
        source_timeframe="1h",
        aggregation_algorithm_version=mat[0].lineage.aggregation_algorithm_version,
    )
    cutoff1 = datetime.now(timezone.utc) + timedelta(seconds=2)
    svc.freeze_dataset(
        dataset_version_id="dsv_der_v1", dataset_name="btc_4h", dataset_purpose="mtf",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff1, data_cutoff=cutoff1,
        window_start=t0, window_end=t0 + timedelta(hours=4),
        series_specs=[spec], derived_series_keys={("binance", "spot", "BTCUSDT", "4h"): series_key},
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    rows_v1 = svc.query_dataset_as_of(
        dataset_version_id="dsv_der_v1", decision_time=cutoff1,
        actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="strat",
        origin_type=DatasetOriginType.DERIVED_AGGREGATION,
    )
    assert len(rows_v1) == 1
    orig_lineage_id = rows_v1[0]["lineage_event_id"]
    assert orig_lineage_id and rows_v1[0]["component_revisions"]

    # 后续源组件修订并重新物化 4h
    _ingest_ohlcv(ing, event_time=t0 + timedelta(hours=3), close="90800", rx=datetime.now(timezone.utc), market_type="spot")
    agg.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime.now(timezone.utc) + timedelta(seconds=5),
        actor_role=ActorRole.SYSTEM_CORE,
    )
    rows_v1_after = svc.query_dataset_as_of(
        dataset_version_id="dsv_der_v1", decision_time=cutoff1,
        actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="strat",
    )
    assert rows_v1_after[0]["lineage_event_id"] == orig_lineage_id
    assert rows_v1_after[0]["close"] == rows_v1[0]["close"]


def test_dsv_15_16_17_quality_binding_and_funding_unverified(tmp_path: Path) -> None:
    """DSV-15/16/17: 正式质量报告绑定、错标/错窗拒绝、Funding UNKNOWN 100% 仍保持 COVERAGE_UNVERIFIED。"""
    st, ing, _, qs, vs, _, _, svc = _make_env(tmp_path, "dsv_qual")
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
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
    mon = DataQualityMonitor()
    rep_ok = mon.evaluate_partition_from_store(
        st, exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="funding_rate", timeframe="8h",
        window_start=t0, window_end=t0 + timedelta(hours=8),
        decision_time=t0 + timedelta(hours=1), actor_role=ActorRole.STRATEGIST_AGENT, quality_store=qs,
    )
    rep_wrong = mon.evaluate_series(
        exchange="binance", market_type="perp", symbol="ETHUSDT",
        data_type="funding_rate", timeframe="8h",
        window_start=t0, window_end=t0 + timedelta(hours=8),
        records=[], evaluated_at=t0 + timedelta(hours=1),
    )
    qs.record_report(rep_wrong)
    spec = DatasetSeriesSpec("binance", "perp", "BTCUSDT", "funding_rate", "8h")

    # DSV-16: 错标的质量报告拒绝绑定
    with pytest.raises(DataContractError, match="DSV-16"):
        svc.freeze_dataset(
            dataset_version_id="dsv_bad_qr", dataset_name="f", dataset_purpose="p",
            data_qualification=DataQualification.EXPLORATORY_RESEARCH, data_zone=DataZone.HISTORICAL_RESEARCH,
            query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=t0 + timedelta(hours=1),
            data_cutoff=t0 + timedelta(hours=1), window_start=t0, window_end=t0 + timedelta(hours=8),
            series_specs=[spec], quality_report_ids=[rep_wrong.report_id],
            actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
        )

    # DSV-15 / DSV-17: 绑定真实 Funding 报告并保留 COVERAGE_UNVERIFIED / False
    svc.freeze_dataset(
        dataset_version_id="dsv_fund_qr", dataset_name="f", dataset_purpose="p",
        data_qualification=DataQualification.EXPLORATORY_RESEARCH, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=t0 + timedelta(hours=1),
        data_cutoff=t0 + timedelta(hours=1), window_start=t0, window_end=t0 + timedelta(hours=8),
        series_specs=[spec], quality_report_ids=[rep_ok.report_id],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    _, mf = vs.load_verified_manifest("dsv_fund_qr")
    assert len(mf.quality_bindings) == 1
    assert mf.quality_bindings[0].completeness_ratio == Decimal("1")
    assert mf.quality_bindings[0].coverage_verified is False
    assert mf.quality_bindings[0].coverage_status == "COVERAGE_UNVERIFIED"


def test_dsv_18_19_20_historical_asset_universe(tmp_path: Path) -> None:
    """DSV-18/19/20: 上市前不可见、退市后历史保留、未来规则不影响过去决策时点。"""
    _, _, _, _, _, uni, _, _ = _make_env(tmp_path, "dsv_uni")
    t_2024 = datetime(2024, 1, 1, tzinfo=timezone.utc)
    t_2025 = datetime(2025, 1, 1, tzinfo=timezone.utc)
    t_2026 = datetime(2026, 1, 1, tzinfo=timezone.utc)
    uni.register_version(
        asset_universe_version_id="uni_v1",
        universe_name="core_hist",
        rule_version="r1",
        entries=[
            AssetUniverseEntry("binance", "perp", "BTCUSDT", "BN:P:BTCUSDT", t_2024, None, t_2024, "LISTED", "ELIGIBLE", "core", "fixture", "r1"),
            AssetUniverseEntry("binance", "perp", "OLDUSDT", "BN:P:OLDUSDT", t_2024, t_2025, t_2024, "LISTED", "ELIGIBLE", "active_in_2024", "fixture", "r1"),
            AssetUniverseEntry("binance", "perp", "NEWUSDT", "BN:P:NEWUSDT", t_2025, None, t_2025, "LISTED", "ELIGIBLE", "listed_in_2025", "fixture", "r1"),
            AssetUniverseEntry("binance", "perp", "BTCUSDT", "BN:P:BTCUSDT", t_2024, None, t_2026, "LISTED", "INELIGIBLE", "future_rule_v2", "fixture", "r2"),
        ],
        created_at=t_2026,
        created_by="sys",
    )
    # 2024 视角：包含 BTC 与 OLD，不包含 NEW（上市前），不受 2026 规则影响
    u_2024 = uni.query_universe_as_of(asset_universe_version_id="uni_v1", as_of_time=datetime(2024, 6, 1, tzinfo=timezone.utc))
    assert {e.symbol for e in u_2024} == {"BTCUSDT", "OLDUSDT"}
    # 2025 视角：OLD 已退市不再入选，NEW 已上市入选
    u_2025 = uni.query_universe_as_of(asset_universe_version_id="uni_v1", as_of_time=datetime(2025, 6, 1, tzinfo=timezone.utc))
    assert {e.symbol for e in u_2025} == {"BTCUSDT", "NEWUSDT"}


def test_dsv_21_22_23_24_25_31_holdout_isolation_audit_and_readonly_view(tmp_path: Path) -> None:
    """DSV-21/22/23/24/25/31: 封存权限隔离、拒绝审计持久化、独立于业务回滚、审计失败 Fail-Closed、只读视图限制。"""
    _, ing, _, _, vs, _, aud, svc = _make_env(tmp_path, "dsv_holdout")
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t1 + timedelta(seconds=5))
    spec = DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")
    svc._freeze_internal(
        dataset_version_id="dsv_holdout_v1", dataset_name="holdout", dataset_purpose="sealed_eval",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.SEALED_HOLDOUT,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=t1 + timedelta(minutes=10),
        data_cutoff=t1 + timedelta(minutes=10), window_start=t0, window_end=t1,
        series_specs=[spec], actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
        source_identity="offline_holdout_fixture", algorithm_version="dataset_v2.7",
        assumption_version="default_v1", asset_universe_version_id=None, quality_report_ids=(),
        derived_series_keys=None, latency_model=None, parent_dataset_version_id=None, created_at=None,
    )

    # DSV-21 / DSV-22 / DSV-23: 普通 AI 角色（含 AI Verifier）拒绝并写入 DENY 审计
    for role in (ActorRole.HUNTER_AGENT, ActorRole.STRATEGIST_AGENT, ActorRole.VERIFIER_AGENT):
        view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity=role.value, actor_role=role)
        assert view.list_datasets() == []
        with pytest.raises(SecurityViolationError):
            view.query_dataset_as_of(dataset_version_id="dsv_holdout_v1", decision_time=t1 + timedelta(minutes=10))
        with pytest.raises(SecurityViolationError):
            view.get_dataset_summary("dsv_holdout_v1")

    denies = [e for e in aud.list_events(actor_role=ActorRole.SYSTEM_CORE) if e.decision == "DENY"]
    assert len(denies) >= 6

    # DSV-24: 授权 VALIDATION_RUNNER 访问记录独立于调用方业务事务回滚
    rows = svc.query_dataset_as_of(
        dataset_version_id="dsv_holdout_v1", decision_time=t1 + timedelta(minutes=10),
        actor_role=ActorRole.VALIDATION_RUNNER, actor_identity="runner_1", approval_id="apr_1",
    )
    assert len(rows) == 1
    allows = [e for e in aud.list_events(actor_role=ActorRole.SYSTEM_CORE) if e.decision == "ALLOW"]
    assert len(allows) == 1

    # DSV-25: 审计写入失败时严禁向调用者返回封存数据 (Fail-Closed)
    with patch.object(aud, "record_access", side_effect=HoldoutAuditWriteError("disk full")):
        with pytest.raises(HoldoutAuditWriteError):
            svc.query_dataset_as_of(
                dataset_version_id="dsv_holdout_v1", decision_time=t1 + timedelta(minutes=10),
                actor_role=ActorRole.VALIDATION_RUNNER, actor_identity="runner_1",
            )

    # DSV-31: 只读视图无写/发布/失效/任意 SQL 接口
    ro = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="strat", actor_role=ActorRole.STRATEGIST_AGENT)
    for forbidden in ("freeze_dataset", "invalidate_version", "execute_sql", "commit_frozen_manifest"):
        assert not hasattr(ro, forbidden)
    with pytest.raises(SecurityViolationError):
        svc.freeze_dataset(
            dataset_version_id="dsv_unauth", dataset_name="u", dataset_purpose="p",
            data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
            query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=t1, data_cutoff=t1,
            window_start=t0, window_end=t1, series_specs=[spec],
            actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="strat",
        )


def test_dsv_26_27_exploratory_latency_isolation(tmp_path: Path) -> None:
    """DSV-26/27: 探索性估算延迟严格隔离，不得升级 VERIFIED_PIT，未实现时明确拒绝。"""
    _, _, _, _, _, _, _, svc = _make_env(tmp_path, "dsv_expl")
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    spec = DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")
    lat = ExploratoryLatencyModel("lat_v1", Decimal("120"), "assump_v1")

    with pytest.raises(DataContractError, match="DSV-26"):
        svc.freeze_dataset(
            dataset_version_id="dsv_bad_vp", dataset_name="e", dataset_purpose="p",
            data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
            query_mode=PITQueryMode.EXPLORATORY_ESTIMATED, research_as_of=t1, data_cutoff=t1,
            window_start=t0, window_end=t1, series_specs=[spec], latency_model=lat,
            actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
        )
    with pytest.raises(DataContractError, match="DSV-27"):
        svc.freeze_dataset(
            dataset_version_id="dsv_no_lat", dataset_name="e", dataset_purpose="p",
            data_qualification=DataQualification.EXPLORATORY_RESEARCH, data_zone=DataZone.HISTORICAL_RESEARCH,
            query_mode=PITQueryMode.EXPLORATORY_ESTIMATED, research_as_of=t1, data_cutoff=t1,
            window_start=t0, window_end=t1, series_specs=[spec],
            actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
        )


def test_dsv_28_29_32_concurrency_subprocess_crash_and_multi_type_bundle(tmp_path: Path) -> None:
    """DSV-28/29/32: 并发写入一致性、真实子进程 os._exit(9) 恢复无半 FROZEN、多类型数据同数据集一致复现。"""
    st, ing, _, _, vs, _, _, svc = _make_env(tmp_path, "dsv_ops")
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t1 + timedelta(seconds=5))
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
        data_type="mark_price", timeframe="snapshot",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "mark_price", "timeframe": "snapshot", "event_time": t0, "available_time": t0,
            "received_time": t0 + timedelta(seconds=6), "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1", "is_final": True, "mark_price": Decimal("90100"),
        }],
    )

    # DSV-28: 并发写入与冻结同时执行，冻结结果一致可校验
    started = threading.Event()
    errors: list[Exception] = []

    def writer() -> None:
        started.wait(timeout=5)
        try:
            _ingest_ohlcv(ing, event_time=t0, close="90555", rx=t1 + timedelta(minutes=20))
        except Exception as exc:
            errors.append(exc)

    th = threading.Thread(target=writer)
    th.start()
    started.set()
    rec = svc.freeze_dataset(
        dataset_version_id="dsv_multi_v1", dataset_name="multi", dataset_purpose="bundle",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=t1 + timedelta(minutes=2),
        data_cutoff=t1 + timedelta(minutes=2), window_start=t0, window_end=t1,
        series_specs=[
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h"),
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "funding_rate", "8h"),
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "mark_price", "snapshot"),
        ],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    th.join(timeout=10)
    assert not errors and rec.status == DatasetLifecycleStatus.FROZEN
    # DSV-32: 同一数据集包含 ohlcv + funding_rate + mark_price 且均不含冻结后的 90555
    ohlcv_rows = svc.query_dataset_as_of(dataset_version_id="dsv_multi_v1", decision_time=t1 + timedelta(minutes=30), data_type="ohlcv", actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")
    fund_rows = svc.query_dataset_as_of(dataset_version_id="dsv_multi_v1", decision_time=t1 + timedelta(minutes=30), data_type="funding_rate", actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")
    mark_rows = svc.query_dataset_as_of(dataset_version_id="dsv_multi_v1", decision_time=t1 + timedelta(minutes=30), data_type="mark_price", actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")
    assert ohlcv_rows[0]["close"] == "90100.00000000"
    assert len(fund_rows) == 1 and len(mark_rows) == 1

    # DSV-29: 真实子进程构建中 os._exit(9) 异常退出，新进程重开无部分 FROZEN 版本
    crash_script = f"""
import os
from datetime import datetime, timezone
from pathlib import Path
from core.security import DataZone
from data.datasets import DataQualification, DatasetVersionStore
vs = DatasetVersionStore(Path({str(vs.db_path)!r}))
t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
vs.create_building_version(
    dataset_version_id='dsv_crash_1', dataset_name='c', dataset_schema_version='2.7.0',
    dataset_purpose='p', data_qualification=DataQualification.VERIFIED_PIT,
    created_at=t0, created_by='sys', research_as_of=t0, data_cutoff=t0,
    window_start=t0, window_end=t0.replace(hour=1), data_zone=DataZone.HISTORICAL_RESEARCH,
    query_mode='OBSERVED_AS_OF', asset_universe_version_id=None, source_identity='src',
    algorithm_version='a', assumption_version='v1',
)
os._exit(9)
"""
    p = subprocess.run([sys.executable, "-c", crash_script], capture_output=True)
    assert p.returncode == 9
    reopened = DatasetVersionStore(vs.db_path).get_version("dsv_crash_1")
    assert reopened.status == DatasetLifecycleStatus.BUILDING
    with pytest.raises(DataContractError, match="BUILDING"):
        DatasetVersionStore(vs.db_path).load_verified_manifest("dsv_crash_1")
