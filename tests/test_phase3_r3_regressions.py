"""PHASE 3 R3 前置失败回归测试（针对 9bc7f8d 基线）。"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from agents.budget import AIBudgetService
from agents.gateway import (
    AIGateway,
    DuplicateIdempotentCallError,
    OfflineMockProvider,
    ProviderResponse,
)
from agents.hunter import DeterministicAnomalyScanner, HunterRunStore, MarketHunterService
from core.config_schema import AIBudgetConfig, load_and_validate_config_dir
from core.database import DatabaseManager
from core.models import Base
from core.security import ActorRole, DataZone
from data.collectors.base import initialize_trusted_data_store
from data.collectors.ingestion import MarketIngestionService
from data.datasets import (
    DataQualification,
    DatasetSeriesSpec,
    DatasetService,
    DatasetVersionStore,
    ReadOnlyResearchDataView,
)
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode


def _budget_cfg() -> AIBudgetConfig:
    return AIBudgetConfig(
        monthly_budget_usd=Decimal("50.00"),
        warning_threshold_ratio=Decimal("0.80"),
        hard_stop_threshold_ratio=Decimal("1.00"),
        max_calls_per_task=10,
        allow_ai_budget_auto_increase=False,
        model_routing={
            "simple_task": "low_cost_fast",
            "complex_research": "high_reasoning",
            "independent_verification": "strict_reasoning",
        },
    )


def _ingest(ing: MarketIngestionService, *, et: datetime, close: str, volume: str = "10") -> None:
    cf = Decimal(close)
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "ohlcv", "timeframe": "1h", "event_time": et, "open_time": et,
            "close_time": et + timedelta(hours=1), "available_time": et + timedelta(hours=1),
            "received_time": et + timedelta(hours=1, seconds=5), "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1", "is_final": True, "open": cf, "high": cf + Decimal("50"),
            "low": cf - Decimal("50"), "close": cf, "volume": Decimal(volume),
        }],
    )


def test_r3_reg_01_duplicate_run_id_must_not_invoke_provider_twice(tmp_path: Path) -> None:
    """A4: 相同 run_id 两次运行，第二轮不得先调用 Provider 产生费用才因重复 run_id 失败。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    for h, c in enumerate(["90000", "90000", "95000"]):
        _ingest(ing, et=t0 + timedelta(hours=h), close=c)
    cutoff = t0 + timedelta(hours=4)
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    svc = DatasetService(version_store=vs, market_store=st)
    svc.freeze_dataset(
        dataset_version_id="dsv_dup_run", dataset_name="d", dataset_purpose="r3",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=3),
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r3", actor_role=ActorRole.HUNTER_AGENT)
    prov = OfflineMockProvider(handler=lambda *a: ProviderResponse('{"hypotheses":[]}', 10, 5, Decimal("1.00"), 5))
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'db.sqlite'}")
    Base.metadata.create_all(mgr.engine)
    hunter = MarketHunterService(
        readonly_view=view,
        gateway=AIGateway(provider=prov, budget_cfg=_budget_cfg()),
        run_store=HunterRunStore(tmp_path / "h.sqlite"),
    )
    hunter.run_once(None, dataset_version_id="dsv_dup_run", decision_time=cutoff, billing_month="2099-01", run_id="run_once_1", session_factory=mgr.session)
    with pytest.raises(ValueError, match="run_id"):
        hunter.run_once(None, dataset_version_id="dsv_dup_run", decision_time=cutoff, billing_month="2099-01", run_id="run_once_1", session_factory=mgr.session)
    assert len(prov.calls) == 1
    mgr.engine.dispose()


def test_r3_reg_02_same_logical_task_different_trace_id_must_dedup(tmp_path: Path) -> None:
    """A3: 相同 logical_task_id 更换 trace_id 重试，不得产生第二次 Provider 派发与费用。"""
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'lt.sqlite'}")
    Base.metadata.create_all(mgr.engine)
    prov = OfflineMockProvider(default_cost_usd=Decimal("1.00"))
    gw = AIGateway(provider=prov, budget_cfg=_budget_cfg())
    gw.call_with_isolated_tx(
        mgr.session, task_type="simple_task", trace_id="trace_A", logical_task_id="task_1",
        system_prompt="s", user_prompt="u", estimated_cost_usd=Decimal("1.00"),
        billing_month="2099-02", idempotency_key="idem_lt_1",
    )
    with pytest.raises(DuplicateIdempotentCallError):
        gw.call_with_isolated_tx(
            mgr.session, task_type="simple_task", trace_id="trace_B", logical_task_id="task_1",
            system_prompt="s", user_prompt="u", estimated_cost_usd=Decimal("1.00"),
            billing_month="2099-02", idempotency_key="idem_lt_1",
        )
    assert len(prov.calls) == 1
    mgr.engine.dispose()


def test_r3_reg_03_volume_baseline_missing_slot_must_not_emit_normal_surge(tmp_path: Path) -> None:
    """B3: 00:00 V=10, 01:00 V=10, 02:00 缺失, 03:00 V=40，不得静默发布普通完整窗口 4x 异常。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    _ingest(ing, et=t0 + timedelta(hours=0), close="90000", volume="10")
    _ingest(ing, et=t0 + timedelta(hours=1), close="90000", volume="10")
    # 02:00 缺失
    _ingest(ing, et=t0 + timedelta(hours=3), close="90000", volume="40")
    cutoff = t0 + timedelta(hours=5)
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    svc = DatasetService(version_store=vs, market_store=st)
    svc.freeze_dataset(
        dataset_version_id="dsv_vgap", dataset_name="vg", dataset_purpose="r3",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=4),
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r3", actor_role=ActorRole.HUNTER_AGENT)
    res = DeterministicAnomalyScanner().scan(view, dataset_version_id="dsv_vgap", decision_time=cutoff)
    assert all(s.anomaly_type != "VOLUME_SURGE" for s in res.signals)
    assert any("volume_baseline_slot_gap" in x for x in res.skipped_reasons)


def test_r3_reg_04_ai_validation_error_must_not_persist_raw_input_secret(tmp_path: Path) -> None:
    """C1: AI 输出 ValidationError 不得将包含敏感标记的原始输入片段写入持久化报告。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    for h, c in enumerate(["90000", "90000", "95000"]):
        _ingest(ing, et=t0 + timedelta(hours=h), close=c)
    cutoff = t0 + timedelta(hours=4)
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    svc = DatasetService(version_store=vs, market_store=st)
    svc.freeze_dataset(
        dataset_version_id="dsv_ve", dataset_name="ve", dataset_purpose="r3",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=3),
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r3", actor_role=ActorRole.HUNTER_AGENT)
    store = HunterRunStore(tmp_path / "h.sqlite")
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'db.sqlite'}")
    Base.metadata.create_all(mgr.engine)
    fake_marker = "SECRET_RAW_SNIPPET_XYZ_987654"
    prov = OfflineMockProvider(
        handler=lambda *a: ProviderResponse(
            json.dumps({"hypotheses": [{"symbol": "BTCUSDT", "title": fake_marker, "rationale": "r", "evidence_signal_ids": 123, "confidence_label": "LOW"}]}),
            10, 10, Decimal("0.01"), 1,
        )
    )
    rep = MarketHunterService(
        readonly_view=view,
        gateway=AIGateway(provider=prov, budget_cfg=_budget_cfg()),
        run_store=store,
    ).run_once(None, dataset_version_id="dsv_ve", decision_time=cutoff, billing_month="2099-03", session_factory=mgr.session)
    assert rep.status == "FAILED" and rep.error_code == "INVALID_AI_OUTPUT"
    con = sqlite3.connect(str(store.db_path))
    raw_json = con.execute("SELECT report_json FROM hunter_runs WHERE run_id = ?", [rep.run_id]).fetchone()[0]
    con.close()
    assert fake_marker not in raw_json
    mgr.engine.dispose()
