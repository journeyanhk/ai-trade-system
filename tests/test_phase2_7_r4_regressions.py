"""PHASE 2.7 R4 — 剩余两组生产 P0 前置失败回归测试（针对 c428a39 基线）。"""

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
    DataQualification,
    DatasetSeriesSpec,
    DatasetService,
    DatasetVersionStore,
    HoldoutAccessAuditor,
)
from data.service import DataServiceUnavailableError, PlatformDataService
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode
from data.validation import DataQualityMonitor, DataQualityStore


def _make_env(tmp_path: Path, name: str):
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    qs = DataQualityStore(tmp_path / f"dq_{name}.sqlite")
    vs = DatasetVersionStore(tmp_path / f"dsv_{name}.sqlite")
    aud = HoldoutAccessAuditor(tmp_path / f"audit_{name}.sqlite")
    svc = DatasetService(
        version_store=vs,
        market_store=st,
        quality_store=qs,
        holdout_auditor=aud,
    )
    return st, ing, qs, vs, aud, svc


def _ingest_ohlcv(ing: MarketIngestionService, *, event_time: datetime, close: str, rx: datetime) -> None:
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "ohlcv", "timeframe": "1h", "event_time": event_time, "open_time": event_time,
            "close_time": event_time + timedelta(hours=1), "available_time": event_time + timedelta(hours=1),
            "received_time": rx, "availability_basis": "OBSERVED_LIVE", "data_version": "v1", "is_final": True,
            "open": Decimal("90000"), "high": Decimal("91000"), "low": Decimal("89000"),
            "close": Decimal(close), "volume": Decimal("10"),
        }],
    )


def test_r4_p0_a_ordinary_research_view_forbids_privileged_role_and_missing_service(tmp_path: Path) -> None:
    """P0-A / DSV-R2-01: 普通研究视图工厂严禁调用方自选高权限角色；未绑定服务时以合法参数调用抛 DataServiceUnavailableError。"""
    st, _, _, _, _, svc = _make_env(tmp_path, "r4_p0a")
    pds_unbound = PlatformDataService(st, config_version_id="cfg_1")
    with pytest.raises(DataServiceUnavailableError):
        pds_unbound.create_dataset_research_view(actor_identity="hunter_1", actor_role=ActorRole.HUNTER_AGENT)

    pds_bound = PlatformDataService(st, config_version_id="cfg_1", dataset_service=svc)
    for priv in (ActorRole.SYSTEM_CORE, ActorRole.HUMAN_ADMIN, ActorRole.VALIDATION_RUNNER):
        with pytest.raises(SecurityViolationError):
            pds_bound.create_dataset_research_view(actor_identity="ai_agent", actor_role=priv)


def test_r4_p0_a_declared_zone_mismatch_with_registered_source_rejected(tmp_path: Path) -> None:
    """P0-A / DSV-R2-05: 冻结声明区域与市场 Store 实际注册区域冲突时必须拒绝。"""
    st, ing, _, _, _, svc = _make_env(tmp_path, "r4_zone_src")
    t0 = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t1 + timedelta(seconds=5))
    # config 中 binance/perp/BTCUSDT/ohlcv/1h 注册为 Historical Research，声明 LIVE_OBSERVATION 必须拒绝
    with pytest.raises(SecurityViolationError):
        svc.freeze_dataset(
            dataset_version_id="dsv_bad_zone", dataset_name="bz", dataset_purpose="p",
            data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.LIVE_OBSERVATION,
            query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=t1 + timedelta(minutes=5),
            data_cutoff=t1 + timedelta(minutes=5), window_start=t0, window_end=t1,
            series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
            actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
        )


def test_r4_p0_b_quality_report_rejects_revision_count_mismatch_before_cutoff(tmp_path: Path) -> None:
    """P0-B / DSV-R2-12: Q1 在 08:05 仅评估 v1 (revision_count=0)，随后补录 08:04 可见的 v2，冻结含 v1+v2 必须拒绝绑定 Q1。"""
    st, ing, qs, _, _, svc = _make_env(tmp_path, "r4_p0b_rev")
    t0 = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t_close + timedelta(seconds=5))  # v1 08:00:05
    mon = DataQualityMonitor()
    q1 = mon.evaluate_partition_from_store(
        st, exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t_close, decision_time=t_close + timedelta(minutes=5),
        actor_role=ActorRole.STRATEGIST_AGENT, quality_store=qs,
    )
    assert q1.revision_count == 0
    # 合法补录 v2（rx=08:04:00，早于 Q1 的 effective_cutoff=08:05:00）
    _ingest_ohlcv(ing, event_time=t0, close="90200", rx=t_close + timedelta(minutes=4))
    spec = DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")
    with pytest.raises(DataContractError):
        svc.freeze_dataset(
            dataset_version_id="dsv_q1_stale_input", dataset_name="sq", dataset_purpose="p",
            data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
            query_mode=PITQueryMode.OBSERVED_AS_OF,
            research_as_of=t_close + timedelta(minutes=5),
            data_cutoff=t_close + timedelta(minutes=5),
            window_start=t0, window_end=t_close,
            series_specs=[spec], quality_report_ids=[q1.report_id],
            actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
        )
