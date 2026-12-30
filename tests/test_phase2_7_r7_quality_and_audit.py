"""PHASE 2.7 R7 工作包 C — P1-03 相同输入不同到期时间质量边界 & DSV-R2-04 封存统一审计验收测试。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole, DataZone, SecurityViolationError
from data.collectors.base import initialize_trusted_data_store
from data.collectors.ingestion import MarketIngestionService
from data.contracts import DataContractError
from data.datasets import (
    AssetUniverseEntry,
    AssetUniverseRegistry,
    DataQualification,
    DatasetManifest,
    DatasetSeriesSpec,
    DatasetService,
    DatasetVersionStore,
    HoldoutAccessAuditor,
)
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode
from data.validation import DataQualityMonitor, DataQualityStore


def test_r7_4_1_p1_03_pre_due_quality_report_rejected_at_later_freeze_cutoff(tmp_path: Path) -> None:
    """R7 4.1 (P1-03): 06:00-08:00 仅 06:00-07:00 一根 K线，Q1(08:00:30, pending=1) 与 Q2(08:05:00, missing=1) 输入摘要相同；
    冻结截止 08:05:00 不得把 Q1 当作完整质量覆盖证明。"""
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    t0 = datetime(2026, 12, 1, 6, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    t2 = t0 + timedelta(hours=2)
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "ohlcv", "timeframe": "1h", "event_time": t0, "open_time": t0, "close_time": t1,
            "available_time": t1, "received_time": t1 + timedelta(seconds=5), "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1", "is_final": True, "open": Decimal("90000"), "high": Decimal("91000"),
            "low": Decimal("89000"), "close": Decimal("90100"), "volume": Decimal("10"),
        }],
    )
    qs = DataQualityStore(tmp_path / "dq.sqlite")
    mon = DataQualityMonitor(receive_grace_seconds=60)
    d1 = t2 + timedelta(seconds=30)   # 08:00:30 (grace 未到)
    d2 = t2 + timedelta(minutes=5)    # 08:05:00 (grace 已过)

    q1 = mon.evaluate_partition_from_store(
        st, exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t2, decision_time=d1, actor_role=ActorRole.STRATEGIST_AGENT, quality_store=qs,
    )
    q2 = mon.evaluate_partition_from_store(
        st, exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t2, decision_time=d2, actor_role=ActorRole.STRATEGIST_AGENT, quality_store=qs,
    )
    assert q1.input_evidence_digest == q2.input_evidence_digest
    assert q1.due_slots == 1 and q1.pending_slots == 1 and q1.missing_slots == 0
    assert q2.due_slots == 2 and q2.pending_slots == 0 and q2.missing_slots == 1
    assert q1.completeness_ratio == Decimal("1")
    assert q2.completeness_ratio == Decimal("0.5")

    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    svc = DatasetService(version_store=vs, market_store=st, quality_store=qs)
    with pytest.raises(DataContractError, match="P1-03"):
        svc.freeze_dataset(
            dataset_version_id="dsv_p1_03_bad", dataset_name="bad", dataset_purpose="p1_03",
            data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
            query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=d2, data_cutoff=d2,
            window_start=t0, window_end=t2,
            series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
            quality_report_ids=[q1.report_id],
            actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
        )

    rec = svc.freeze_dataset(
        dataset_version_id="dsv_p1_03_ok", dataset_name="ok", dataset_purpose="p1_03",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=d2, data_cutoff=d2,
        window_start=t0, window_end=t2,
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        quality_report_ids=[q2.report_id],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    assert rec.status.value == "FROZEN"


def test_r7_4_2_dsv_r2_04_sealed_holdout_unified_deny_audit_no_bypass(tmp_path: Path) -> None:
    """R7 4.2 (DSV-R2-04): 封存生产关闭；受保护摘要、资产池、原始数据对研究角色统一 DENY 且写入独立审计，不可绕过。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    uni = AssetUniverseRegistry(tmp_path / "uni.sqlite")
    aud = HoldoutAccessAuditor(tmp_path / "audit.sqlite")
    uni.register_version(
        asset_universe_version_id="uni_sec", universe_name="sec", rule_version="r1",
        entries=[AssetUniverseEntry("binance", "perp", "BTCUSDT", "BN:P:BTCUSDT", t0 - timedelta(days=1), None, t0 - timedelta(days=1), "LISTED", "ELIGIBLE", "core", "fix", "r1")],
        created_at=t0, created_by="sys",
    )
    mf = DatasetManifest(
        dataset_schema_version="2.7.0", dataset_name="sealed_ds", dataset_purpose="holdout_guard",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.SEALED_HOLDOUT,
        query_mode="OBSERVED_AS_OF", research_as_of=t1, data_cutoff=t1, window_start=t0, window_end=t1,
        asset_universe_version_id="uni_sec", asset_universe_digest=uni.get_version_meta("uni_sec")[0],
        asset_universe_rule_version="r1", source_identity="fix", algorithm_version="v1", assumption_version="v1",
        series_specs=(DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h"),), records=(),
    )
    vs.commit_frozen_manifest(dataset_version_id="dsv_sealed_r7", manifest=mf, created_at=t1, created_by="sys")
    svc = DatasetService(version_store=vs, market_store=st, universe_registry=uni, holdout_auditor=aud)

    # 1) 原始数据访问 DENY + 审计
    with pytest.raises(SecurityViolationError):
        svc.query_dataset_as_of(
            dataset_version_id="dsv_sealed_r7", decision_time=t1,
            actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="strat_r7",
        )
    # 2) 绑定资产池访问 DENY + 审计
    with pytest.raises(SecurityViolationError):
        svc.query_bound_universe_as_of(
            dataset_version_id="dsv_sealed_r7", as_of_time=t0,
            actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="strat_r7",
        )
    # 3) 正式 freeze_dataset 严禁创建 SEALED_HOLDOUT
    with pytest.raises(SecurityViolationError):
        svc.freeze_dataset(
            dataset_version_id="dsv_sealed_forbidden", dataset_name="no", dataset_purpose="no",
            data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.SEALED_HOLDOUT,
            query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=t1, data_cutoff=t1,
            window_start=t0, window_end=t1,
            series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
            actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
        )

    events = aud.list_events(actor_role=ActorRole.SYSTEM_CORE, resource_identity="dsv_sealed_r7")
    assert len(events) >= 2
    assert all(ev.decision == "DENY" for ev in events)
