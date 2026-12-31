"""PHASE 3 R5 验收测试：原子 finalize 回滚、BILLING_UNKNOWN 全生命周期、正式并发 same-run_id、Funding F1->F2 修订隔离。"""

from __future__ import annotations

import json
import sqlite3
import threading
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import select

from agents.budget import AIBudgetService, AIBudgetStateError
from agents.gateway import OfflineMockProvider, ProviderResponse
from agents.hunter import DeterministicAnomalyScanner, HunterRunStore, MarketHunterService
from agents.hunter.models import HunterRunReport
from core.bootstrap import bootstrap_system
from core.config_schema import AIBudgetConfig, load_and_validate_config_dir
from core.database import DatabaseManager
from core.models import AIBudgetReservation, AIBudgetUsage, Base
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


def test_r5_acc_01_finalize_claimed_run_atomic_rollback_on_trigger(tmp_path: Path) -> None:
    """R5-A2: hunter_run_claims 更新失败时，单事务必须整体回滚，hunter_runs 与 claim_status 均保持未提交状态。"""
    store = HunterRunStore(tmp_path / "atomic.sqlite")
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    store.claim_run(
        run_id="run_atom_1", logical_task_id="lt_atom_1", trace_id="tr_atom_1",
        dataset_version_id="dsv_atom", decision_time=t0,
    )
    con = sqlite3.connect(str(store.db_path))
    con.execute(
        """
        CREATE TRIGGER block_claim_update
        BEFORE UPDATE ON hunter_run_claims
        WHEN NEW.run_id = 'run_atom_1'
        BEGIN
            SELECT RAISE(ABORT, 'simulated_claim_update_failure');
        END;
        """
    )
    con.commit()
    con.close()

    rep = HunterRunReport(
        run_id="run_atom_1", trace_id="tr_atom_1", dataset_version_id="dsv_atom",
        manifest_digest="mf_atom", decision_time=t0, status="NO_ANOMALIES",
        scanned_symbols=(),
    )
    with pytest.raises(sqlite3.IntegrityError, match="simulated_claim_update_failure"):
        store.finalize_claimed_run(rep)

    con = sqlite3.connect(str(store.db_path))
    run_row = con.execute("SELECT 1 FROM hunter_runs WHERE run_id = 'run_atom_1'").fetchone()
    claim_status = con.execute("SELECT claim_status FROM hunter_run_claims WHERE run_id = 'run_atom_1'").fetchone()[0]
    con.close()
    assert run_row is None
    assert claim_status == "CLAIMED"


def test_r5_acc_02_billing_unknown_full_lifecycle(tmp_path: Path) -> None:
    """R5-C1: BILLING_UNKNOWN 禁止普通 settle/release，仅受信任管理员可对账确认已收费或未收费且禁止重复对账。"""
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'bu.sqlite'}")
    Base.metadata.create_all(mgr.engine)
    cfg = _budget_cfg()
    with mgr.session() as db:
        r1, _ = AIBudgetService.reserve_budget(
            db, budget_cfg=cfg, task_type="t1", model_tier="low_cost_fast",
            estimated_cost_usd=Decimal("5.00"), trace_id="tr_bu1", billing_month="2099-02",
        )
        AIBudgetService.mark_billing_unknown(db, budget_cfg=cfg, reservation_id=r1.reservation_id)
        with pytest.raises(AIBudgetStateError):
            AIBudgetService.settle_reservation(
                db, budget_cfg=cfg, reservation_id=r1.reservation_id,
                actual_cost_usd=Decimal("1.00"), input_tokens=1, output_tokens=1, latency_ms=1, outcome="OK",
            )
        with pytest.raises(AIBudgetStateError):
            AIBudgetService.release_reservation(db, budget_cfg=cfg, reservation_id=r1.reservation_id)
        with pytest.raises(SecurityViolationError):
            AIBudgetService.reconcile_unknown_reservation(
                db, budget_cfg=cfg, reservation_id=r1.reservation_id,
                actor_role=ActorRole.HUNTER_AGENT, confirmed_billed=True, actual_cost_usd=Decimal("2.50"),
            )
        st1 = AIBudgetService.reconcile_unknown_reservation(
            db, budget_cfg=cfg, reservation_id=r1.reservation_id,
            actor_role=ActorRole.HUMAN_ADMIN, confirmed_billed=True, actual_cost_usd=Decimal("2.50"),
            input_tokens=10, output_tokens=5, latency_ms=20,
        )
        assert st1.spent_usd == Decimal("2.50000000")
        assert st1.reserved_usd == Decimal("0.00000000")
        with pytest.raises(AIBudgetStateError):
            AIBudgetService.reconcile_unknown_reservation(
                db, budget_cfg=cfg, reservation_id=r1.reservation_id,
                actor_role=ActorRole.HUMAN_ADMIN, confirmed_billed=False,
            )

        r2, _ = AIBudgetService.reserve_budget(
            db, budget_cfg=cfg, task_type="t2", model_tier="low_cost_fast",
            estimated_cost_usd=Decimal("4.00"), trace_id="tr_bu2", billing_month="2099-02",
        )
        AIBudgetService.mark_billing_unknown(db, budget_cfg=cfg, reservation_id=r2.reservation_id)
        st2 = AIBudgetService.reconcile_unknown_reservation(
            db, budget_cfg=cfg, reservation_id=r2.reservation_id,
            actor_role=ActorRole.SYSTEM_CORE, confirmed_billed=False,
        )
        assert st2.spent_usd == Decimal("2.50000000")
        assert st2.reserved_usd == Decimal("0.00000000")
    mgr.engine.dispose()


def test_r5_acc_03_formal_runtime_concurrent_same_run_id_with_pause(tmp_path: Path) -> None:
    """R5-A5: 正式 from_runtime() 并发同 run_id 在 Provider 暂停期间竞争，仅胜者调用 Provider 且 Usage/claim 状态一致。"""
    db_url = f"sqlite:///{tmp_path / 'rt_conc.sqlite'}"
    alembic_cfg = Config("alembic.ini")
    alembic_cfg.set_main_option("sqlalchemy.url", db_url)
    command.upgrade(alembic_cfg, "head")
    settings = AppSettings(
        app_env="development", trading_mode="paper", database_url=db_url,
        duckdb_path=tmp_path / "rt_conc.duckdb", parquet_root=tmp_path / "pq",
        log_dir=tmp_path / "logs", config_dir=Path("./config"), admin_api_token="dev_strong_token_123456",
    )
    boot_res, db_mgr, duck = bootstrap_system(settings)
    assert boot_res.active_config is not None
    initialize_trusted_data_store(duck, config=boot_res.active_config, actor_role=ActorRole.SYSTEM_CORE, freeze=True)

    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    ing = MarketIngestionService(duck)
    for h, (c, v) in enumerate([("90000", "10"), ("90000", "10"), ("96000", "50")]):
        _ingest_bar(ing, et=t0 + timedelta(hours=h), close=c, volume=v)
    cutoff = t0 + timedelta(hours=4)
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    dsvc = DatasetService(version_store=vs, market_store=duck)
    dsvc.freeze_dataset(
        dataset_version_id="dsv_conc5", dataset_name="conc", dataset_purpose="r5",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=3),
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    pds = PlatformDataService.initialize_from_runtime(settings, actor_role=ActorRole.SYSTEM_CORE, dataset_service=dsvc)
    run_store = HunterRunStore(tmp_path / "h_conc.sqlite")

    in_provider = threading.Event()
    release_provider = threading.Event()
    call_count = 0
    count_lock = threading.Lock()

    def _handler(model_tier: str, sys_p: str, usr_p: str, max_tokens: int) -> ProviderResponse:
        nonlocal call_count
        with count_lock:
            call_count += 1
        in_provider.set()
        assert release_provider.wait(timeout=10)
        payload = json.loads(usr_p)
        sig_id = payload["signals"][0]["signal_id"]
        return ProviderResponse(
            content=json.dumps({
                "hypotheses": [{
                    "symbol": "BTCUSDT",
                    "title": "Jump anomaly",
                    "rationale": "Price jumped sharply.",
                    "evidence_signal_ids": [sig_id],
                    "confidence_label": "MEDIUM",
                }]
            }),
            input_tokens=100, output_tokens=40, actual_cost_usd=Decimal("0.02"), latency_ms=15,
            provider_name="offline_mock",
        )

    hunter = MarketHunterService.from_runtime(
        platform_data_service=pds, db_mgr=db_mgr,
        provider=OfflineMockProvider(handler=_handler),
        actor_identity="hunter:r5_conc", run_store=run_store,
    )
    winner_reports: list[HunterRunReport] = []
    loser_errors: list[Exception] = []

    def _run_winner() -> None:
        winner_reports.append(
            hunter.run_once(
                dataset_version_id="dsv_conc5", decision_time=cutoff,
                run_id="run_same_r5", trace_id="tr_w",
            )
        )

    def _run_loser() -> None:
        try:
            hunter.run_once(
                dataset_version_id="dsv_conc5", decision_time=cutoff,
                run_id="run_same_r5", trace_id="tr_l",
            )
        except Exception as exc:
            loser_errors.append(exc)

    th_w = threading.Thread(target=_run_winner)
    th_w.start()
    assert in_provider.wait(timeout=10)
    th_l = threading.Thread(target=_run_loser)
    th_l.start()
    th_l.join(timeout=10)
    release_provider.set()
    th_w.join(timeout=10)

    assert not th_w.is_alive() and not th_l.is_alive()
    assert call_count == 1
    assert len(winner_reports) == 1
    assert winner_reports[0].status == "COMPLETED"
    assert len(loser_errors) == 1
    assert isinstance(loser_errors[0], ValueError)

    with db_mgr.session() as db:
        usages = db.execute(select(AIBudgetUsage)).scalars().all()
        reservations = db.execute(select(AIBudgetReservation)).scalars().all()
        assert len(usages) == 1
        assert len(reservations) == 1
        assert usages[0].usage_id == winner_reports[0].ai_usage_id
        assert reservations[0].status == "SETTLED"

    con = sqlite3.connect(str(run_store.db_path))
    claim_status = con.execute("SELECT claim_status FROM hunter_run_claims WHERE run_id = 'run_same_r5'").fetchone()[0]
    con.close()
    assert claim_status == winner_reports[0].status
    db_mgr.engine.dispose()


def test_r5_acc_04_funding_revision_f1_to_f2_pit_isolation(tmp_path: Path) -> None:
    """R5-C4 / MH-R1-29: V2 修订已有 Funding F1->F2 时，在旧 decision_time 扫描结果不变，在晚 decision_time 可见 F2。"""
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
            "data_version": "v1", "is_final": True, "rate_kind": "SETTLED", "funding_rate": Decimal("0.0001"),
        }],
    )
    old_cutoff = t0 + timedelta(hours=1)
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    svc = DatasetService(version_store=vs, market_store=st)
    svc.freeze_dataset(
        dataset_version_id="dsv_f_v1", dataset_name="fv1", dataset_purpose="r5",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=old_cutoff, data_cutoff=old_cutoff,
        window_start=t0, window_end=old_cutoff,
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "funding_rate", "8h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    # 晚到达修订 F1 -> F2
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "funding_rate", "timeframe": "8h", "event_time": t0, "available_time": t0,
            "received_time": t0 + timedelta(hours=2), "availability_basis": "OBSERVED_LIVE",
            "data_version": "v2", "is_final": True, "rate_kind": "SETTLED", "funding_rate": Decimal("0.0020"),
        }],
    )
    late_cutoff = t0 + timedelta(hours=3)
    svc.freeze_dataset(
        dataset_version_id="dsv_f_v2", dataset_name="fv2", dataset_purpose="r5",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=late_cutoff, data_cutoff=late_cutoff,
        window_start=t0, window_end=late_cutoff,
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "funding_rate", "8h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r5", actor_role=ActorRole.HUNTER_AGENT)
    scanner = DeterministicAnomalyScanner()
    res_old = scanner.scan(view, dataset_version_id="dsv_f_v2", decision_time=old_cutoff)
    res_v1 = scanner.scan(view, dataset_version_id="dsv_f_v1", decision_time=old_cutoff)
    res_late = scanner.scan(view, dataset_version_id="dsv_f_v2", decision_time=late_cutoff)
    assert res_old.signals == ()
    assert res_v1.signals == ()
    assert len(res_late.signals) == 1
    assert res_late.signals[0].anomaly_type == "FUNDING_EXTREME"
