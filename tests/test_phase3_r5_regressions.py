"""PHASE 3 R5 前置失败回归测试（针对 082f81e 基线）。"""

from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from agents.budget import AIBudgetService, AIBudgetStateError
from agents.gateway import OfflineMockProvider, ProviderResponse
from agents.hunter import DeterministicAnomalyScanner, HunterRunStore, MarketHunterService
from core.bootstrap import bootstrap_system
from core.config_schema import AIBudgetConfig, load_and_validate_config_dir
from core.database import DatabaseManager
from core.models import Base
from core.security import ActorRole, DataZone, SecurityViolationError
from core.settings import AppSettings
from data.collectors.base import initialize_trusted_data_store
from data.collectors.ingestion import MarketIngestionService
from data.datasets import (
    DataQualification,
    DatasetSeriesSpec,
    DatasetService,
    DatasetVersionStore,
    ReadOnlyResearchDataView,
)
from data.service import PlatformDataService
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


def _ingest_bar(ing: MarketIngestionService, *, et: datetime, close: str, volume: str = "10") -> None:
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


def test_r5_reg_01_ordinary_settle_must_reject_billing_unknown_including_zero(tmp_path: Path) -> None:
    """R5-C1: 普通 settle_reservation 不得直接结算 BILLING_UNKNOWN（包括 actual_cost_usd=0）。"""
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'b5.sqlite'}")
    Base.metadata.create_all(mgr.engine)
    cfg = _budget_cfg()
    with mgr.session() as db:
        res, _ = AIBudgetService.reserve_budget(
            db, budget_cfg=cfg, task_type="t", model_tier="low_cost_fast",
            estimated_cost_usd=Decimal("10.00"), trace_id="tr_u5", billing_month="2099-01",
        )
        AIBudgetService.mark_billing_unknown(db, budget_cfg=cfg, reservation_id=res.reservation_id)
        with pytest.raises(AIBudgetStateError, match="RESERVED"):
            AIBudgetService.settle_reservation(
                db, budget_cfg=cfg, reservation_id=res.reservation_id,
                actual_cost_usd=Decimal("0"), input_tokens=0, output_tokens=0, latency_ms=0, outcome="BAD",
            )
    mgr.engine.dispose()


def test_r5_reg_02_formal_hunter_forbids_caller_idempotency_key_override(tmp_path: Path) -> None:
    """R5-A1: 正式 from_runtime 模式下禁止普通调用方自行传入 idempotency_key 绕过任务级幂等。"""
    from alembic import command
    from alembic.config import Config

    db_url = f"sqlite:///{tmp_path / 'rt5.sqlite'}"
    alembic_cfg = Config("alembic.ini")
    alembic_cfg.set_main_option("sqlalchemy.url", db_url)
    command.upgrade(alembic_cfg, "head")
    settings = AppSettings(
        app_env="development", trading_mode="paper", database_url=db_url,
        duckdb_path=tmp_path / "rt5.duckdb", parquet_root=tmp_path / "pq",
        log_dir=tmp_path / "logs", config_dir=Path("./config"), admin_api_token="dev_strong_token_123456",
    )
    boot_res, db_mgr, duck = bootstrap_system(settings)
    assert boot_res.active_config is not None
    initialize_trusted_data_store(duck, config=boot_res.active_config, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    pds = PlatformDataService.initialize_from_runtime(settings, actor_role=ActorRole.SYSTEM_CORE, dataset_service=DatasetService(version_store=DatasetVersionStore(tmp_path / "dsv.sqlite"), market_store=duck))
    hunter = MarketHunterService.from_runtime(
        platform_data_service=pds, db_mgr=db_mgr, provider=OfflineMockProvider(),
        actor_identity="hunter:r5", run_store=HunterRunStore(tmp_path / "h.sqlite"),
    )
    with pytest.raises(SecurityViolationError, match="idempotency_key"):
        hunter.run_once(
            dataset_version_id="dsv_any",
            decision_time=datetime(2026, 12, 1, 1, 0, tzinfo=timezone.utc),
            idempotency_key="caller_custom_key_bypass",
        )
    db_mgr.engine.dispose()


def test_r5_reg_03_no_anomalies_branch_must_finalize_claim_status(tmp_path: Path) -> None:
    """R5-A2: NO_ANOMALIES 保存报告后，hunter_run_claims.claim_status 不得停留在 CLAIMED。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    for h in range(3):
        _ingest_bar(ing, et=t0 + timedelta(hours=h), close="90000", volume="10")
    cutoff = t0 + timedelta(hours=4)
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    svc = DatasetService(version_store=vs, market_store=st)
    svc.freeze_dataset(
        dataset_version_id="dsv_na5", dataset_name="na", dataset_purpose="r5",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=3),
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r5", actor_role=ActorRole.HUNTER_AGENT)
    store = HunterRunStore(tmp_path / "h.sqlite")
    from agents.gateway import AIGateway
    rep = MarketHunterService(
        readonly_view=view, gateway=AIGateway(provider=OfflineMockProvider(), budget_cfg=_budget_cfg()), run_store=store
    ).run_once(None, dataset_version_id="dsv_na5", decision_time=cutoff, run_id="run_na5")
    assert rep.status == "NO_ANOMALIES"
    con = sqlite3.connect(str(store.db_path))
    claim_status = con.execute("SELECT claim_status FROM hunter_run_claims WHERE run_id = ?", [rep.run_id]).fetchone()[0]
    con.close()
    assert claim_status == "NO_ANOMALIES"


def test_r5_reg_04_legacy_report_without_claim_must_block_rerun(tmp_path: Path) -> None:
    """R5-A3: 存在 hunter_runs 历史记录但 hunter_run_claims 为空时，重复 run_id 必须拒绝。"""
    store = HunterRunStore(tmp_path / "h_leg.sqlite")
    con = sqlite3.connect(str(store.db_path))
    con.execute(
        "INSERT INTO hunter_runs VALUES ('run_old_r3','tr1','d1','m1','2026-12-01T00:00:00+00:00','NO_ANOMALIES','dig','{}','2026-12-01T00:00:00+00:00')"
    )
    con.commit()
    con.close()
    with pytest.raises(ValueError, match="run_old_r3"):
        store.claim_run(
            run_id="run_old_r3", logical_task_id="lt1", trace_id="tr2",
            dataset_version_id="d1", decision_time=datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc),
        )


def test_r5_reg_05_single_series_two_detectors_counts_1_and_2(tmp_path: Path) -> None:
    """R5-B5: 一个 OHLCV 系列同时完成 PRICE_JUMP 与 VOLUME_SURGE 两个检测器时，evaluated_series_count=1 且 completed_detectors_count=2。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    for h, (c, v) in enumerate([("90000", "10"), ("90000", "10"), ("95000", "40")]):
        _ingest_bar(ing, et=t0 + timedelta(hours=h), close=c, volume=v)
    cutoff = t0 + timedelta(hours=4)
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    svc = DatasetService(version_store=vs, market_store=st)
    svc.freeze_dataset(
        dataset_version_id="dsv_cnt", dataset_name="c", dataset_purpose="r5",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=3),
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r5", actor_role=ActorRole.HUNTER_AGENT)
    res = DeterministicAnomalyScanner().scan(view, dataset_version_id="dsv_cnt", decision_time=cutoff)
    assert res.evaluated_series_count == 1
    assert res.completed_detectors_count == 2


def test_r5_reg_06_stale_funding_must_not_trigger_fresh_extreme_signal(tmp_path: Path) -> None:
    """R5-B4: 决策时点之前超过 24h 的陈旧 SETTLED Funding 不得作为当前新鲜极端 Funding 异常。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "funding_rate", "timeframe": "8h", "event_time": t0, "available_time": t0,
            "received_time": t0 + timedelta(seconds=5), "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1", "is_final": True, "rate_kind": "SETTLED", "funding_rate": Decimal("0.0020"),
        }],
    )
    stale_decision = t0 + timedelta(hours=36)
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    svc = DatasetService(version_store=vs, market_store=st)
    svc.freeze_dataset(
        dataset_version_id="dsv_stale_f", dataset_name="sf", dataset_purpose="r5",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=stale_decision, data_cutoff=stale_decision,
        window_start=t0, window_end=stale_decision,
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "funding_rate", "8h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r5", actor_role=ActorRole.HUNTER_AGENT)
    res = DeterministicAnomalyScanner().scan(view, dataset_version_id="dsv_stale_f", decision_time=stale_decision)
    assert res.signals == ()
    assert any("funding_stale" in x for x in res.skipped_reasons)
