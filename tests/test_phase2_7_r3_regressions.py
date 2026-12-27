"""PHASE 2.7 R3 — FINAL BOUNDED CLOSURE 三组生产 P0 前置失败回归测试（针对 5228524 基线）。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole, DataZone
from data.collectors.base import initialize_trusted_data_store
from data.collectors.ingestion import MarketIngestionService
from data.contracts import DataContractError
from data.datasets import (
    AssetUniverseEntry,
    AssetUniverseRegistry,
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
    uni = AssetUniverseRegistry(tmp_path / f"uni_{name}.sqlite")
    aud = HoldoutAccessAuditor(tmp_path / f"audit_{name}.sqlite")
    svc = DatasetService(
        version_store=vs,
        market_store=st,
        quality_store=qs,
        universe_registry=uni,
        holdout_auditor=aud,
    )
    return st, ing, qs, vs, uni, aud, svc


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


def test_r3_p0_a_platform_data_service_refuses_caller_supplied_dataset_service(tmp_path: Path) -> None:
    """P0-A: 未在运行期绑定 dataset_service 时，禁止研究调用者临时传入外部可写服务。"""
    st, _, _, _, _, _, svc = _make_env(tmp_path, "r3_p0a")
    pds = PlatformDataService(st, config_version_id="cfg_1")
    with pytest.raises((DataServiceUnavailableError, TypeError)):
        pds.create_dataset_research_view(
            actor_identity="hunter_1",
            actor_role=ActorRole.HUNTER_AGENT,
            dataset_service=svc,
        )


def test_r3_p0_b_quality_report_stale_revision_and_missing_store_rejected(tmp_path: Path) -> None:
    """P0-B: 08:05 Q1 只评估 v1，08:08 新增 v2，08:10 冻结 v1+v2 不得宣称 Q1 完整覆盖；quality_store=None 重开不得静默跳过。"""
    st, ing, qs, vs, _, _, svc = _make_env(tmp_path, "r3_p0b")
    t0 = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t_close + timedelta(seconds=5))  # v1 08:00:05
    mon = DataQualityMonitor()
    q1 = mon.evaluate_partition_from_store(
        st, exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t_close, decision_time=t_close + timedelta(minutes=5),
        actor_role=ActorRole.STRATEGIST_AGENT, quality_store=qs,
    )
    _ingest_ohlcv(ing, event_time=t0, close="90200", rx=t_close + timedelta(minutes=8))  # v2 08:08:00
    spec = DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")
    with pytest.raises(DataContractError):
        svc.freeze_dataset(
            dataset_version_id="dsv_stale_q1", dataset_name="sq", dataset_purpose="p",
            data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
            query_mode=PITQueryMode.OBSERVED_AS_OF,
            research_as_of=t_close + timedelta(minutes=10),
            data_cutoff=t_close + timedelta(minutes=10),
            window_start=t0, window_end=t_close,
            series_specs=[spec], quality_report_ids=[q1.report_id],
            actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
        )

    # 合法绑定 Q1 到 08:05 数据集后，使用未配置 quality_store 的新服务读取必须拒绝（不得静默跳过校验）
    svc.freeze_dataset(
        dataset_version_id="dsv_ok_q1", dataset_name="oq", dataset_purpose="p",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
        research_as_of=t_close + timedelta(minutes=5),
        data_cutoff=t_close + timedelta(minutes=5),
        window_start=t0, window_end=t_close,
        series_specs=[spec], quality_report_ids=[q1.report_id],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    svc_no_qs = DatasetService(version_store=vs, market_store=st, quality_store=None)
    with pytest.raises(DataContractError):
        svc_no_qs.query_dataset_as_of(
            dataset_version_id="dsv_ok_q1",
            decision_time=t_close + timedelta(minutes=5),
            actor_role=ActorRole.STRATEGIST_AGENT,
            actor_identity="s",
        )


def test_r3_p0_c_bound_universe_default_decision_time_uses_as_of_time(tmp_path: Path) -> None:
    """P0-C: 冻结截止 2026 年末时，查询 2024 资产池省略 decision_time 必须仅使用 2024 当时已知资格。"""
    _, ing, _, _, uni, _, svc = _make_env(tmp_path, "r3_p0c")
    t_2024 = datetime(2024, 1, 1, tzinfo=timezone.utc)
    t_2026 = datetime(2026, 1, 1, tzinfo=timezone.utc)
    t_2026_end = datetime(2026, 12, 31, tzinfo=timezone.utc)
    _ingest_ohlcv(ing, event_time=t_2024, close="90100", rx=t_2024 + timedelta(hours=1, seconds=5))
    uni.register_version(
        asset_universe_version_id="uni_r3_def", universe_name="u", rule_version="r1",
        entries=[
            AssetUniverseEntry("binance", "perp", "BTCUSDT", "BN:P:BTCUSDT", t_2024, None, t_2024, "LISTED", "ELIGIBLE", "ok", "fix", "r1"),
            AssetUniverseEntry("binance", "perp", "BTCUSDT", "BN:P:BTCUSDT", t_2024, None, t_2026, "LISTED", "INELIGIBLE", "retro_2026", "fix", "r2"),
        ],
        created_at=t_2026_end, created_by="sys",
    )
    svc.freeze_dataset(
        dataset_version_id="dsv_u_2026", dataset_name="u", dataset_purpose="p",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=t_2026_end, data_cutoff=t_2026_end,
        window_start=t_2024, window_end=t_2024 + timedelta(hours=1),
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        asset_universe_version_id="uni_r3_def",
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    # 省略 decision_time -> 必须缺省为 as_of_time (2024-06-01)，BTCUSDT 仍为 ELIGIBLE
    u_2024_default = svc.query_bound_universe_as_of(
        dataset_version_id="dsv_u_2026",
        as_of_time=datetime(2024, 6, 1, tzinfo=timezone.utc),
    )
    assert [e.symbol for e in u_2024_default] == ["BTCUSDT"]
    # 显式传入 decision_time=2026-06-01 -> 允许看到 2026 追溯排除规则
    u_2024_known_2026 = svc.query_bound_universe_as_of(
        dataset_version_id="dsv_u_2026",
        as_of_time=datetime(2024, 6, 1, tzinfo=timezone.utc),
        decision_time=datetime(2026, 6, 1, tzinfo=timezone.utc),
    )
    assert u_2024_known_2026 == []
