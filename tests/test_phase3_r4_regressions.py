"""PHASE 3 R4 前置失败回归测试（针对 5f611bf 基线）。"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from agents.budget import AIBudgetService, AIBudgetStateError
from agents.gateway import AIGateway, OfflineMockProvider, ProviderResponse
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


def test_r4_reg_01_unknown_release_public_bool_must_be_blocked(tmp_path: Path) -> None:
    """Work Package C: 旧公开 release_reservation(allow_unknown_release=True) 必须被关闭，不能绕过对账接口。"""
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'b.sqlite'}")
    Base.metadata.create_all(mgr.engine)
    cfg = _budget_cfg()
    with mgr.session() as db:
        res, _ = AIBudgetService.reserve_budget(
            db, budget_cfg=cfg, task_type="t", model_tier="low_cost_fast",
            estimated_cost_usd=Decimal("10.00"), trace_id="tr_u", billing_month="2099-01",
        )
        AIBudgetService.mark_billing_unknown(db, budget_cfg=cfg, reservation_id=res.reservation_id)
        with pytest.raises((TypeError, AIBudgetStateError)):
            AIBudgetService.release_reservation(
                db, budget_cfg=cfg, reservation_id=res.reservation_id, allow_unknown_release=True  # type: ignore[call-arg]
            )
    mgr.engine.dispose()


def test_r4_reg_02_completed_report_must_preserve_partial_coverage(tmp_path: Path) -> None:
    """Work Package D1: Scanner 为 PARTIAL 时，COMPLETED 报告必须保留 coverage_status='PARTIAL' 与真实计数。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    # 仅 2 根连续 K线：PRICE_JUMP 可执行并触发，但成交量基准样本不足 -> PARTIAL
    _ingest_bar(ing, et=t0, close="90000")
    _ingest_bar(ing, et=t0 + timedelta(hours=1), close="95000")
    cutoff = t0 + timedelta(hours=3)
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    svc = DatasetService(version_store=vs, market_store=st)
    svc.freeze_dataset(
        dataset_version_id="dsv_part", dataset_name="p", dataset_purpose="r4",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=2),
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r4", actor_role=ActorRole.HUNTER_AGENT)
    def _ok_llm(*a):
        sig_id = json.loads(a[2])["signals"][0]["signal_id"]
        return ProviderResponse(
            json.dumps({"hypotheses": [{"symbol": "BTCUSDT", "title": "jump", "rationale": "r", "evidence_signal_ids": [sig_id], "confidence_label": "LOW"}]}),
            20, 10, Decimal("0.50"), 5,
        )
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'db.sqlite'}")
    Base.metadata.create_all(mgr.engine)
    store = HunterRunStore(tmp_path / "h.sqlite")
    rep = MarketHunterService(
        readonly_view=view,
        gateway=AIGateway(provider=OfflineMockProvider(handler=_ok_llm), budget_cfg=_budget_cfg()),
        run_store=store,
    ).run_once(None, dataset_version_id="dsv_part", decision_time=cutoff, billing_month="2099-02", session_factory=mgr.session)
    assert rep.status == "COMPLETED"
    assert rep.coverage_status == "PARTIAL"
    assert rep.series_count == 1
    assert rep.skipped_detectors_count >= 1
    mgr.engine.dispose()


def test_r4_reg_03_funding_only_series_must_be_counted(tmp_path: Path) -> None:
    """Work Package D2: Funding-only 有效扫描的 series_count 必须为 1，而不是 0。"""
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
            "data_version": "v1", "is_final": True, "rate_kind": "SETTLED", "funding_rate": Decimal("0.0010"),
        }],
    )
    cutoff = t0 + timedelta(hours=1)
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    svc = DatasetService(version_store=vs, market_store=st)
    svc.freeze_dataset(
        dataset_version_id="dsv_fo", dataset_name="fo", dataset_purpose="r4",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=cutoff,
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "funding_rate", "8h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r4", actor_role=ActorRole.HUNTER_AGENT)
    res = DeterministicAnomalyScanner().scan(view, dataset_version_id="dsv_fo", decision_time=cutoff)
    assert len(res.signals) == 1
    assert res.series_count == 1


def test_r4_reg_04_same_logical_task_no_explicit_key_different_trace_must_dedup(tmp_path: Path) -> None:
    """Work Package A1: 相同 logical_task_id，不显式提供 run_id 与 idempotency_key，更换 trace_id 不得二次派发。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    for h, c in enumerate(["90000", "90000", "95000"]):
        _ingest_bar(ing, et=t0 + timedelta(hours=h), close=c)
    cutoff = t0 + timedelta(hours=4)
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    svc = DatasetService(version_store=vs, market_store=st)
    svc.freeze_dataset(
        dataset_version_id="dsv_lt2", dataset_name="lt", dataset_purpose="r4",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=3),
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r4", actor_role=ActorRole.HUNTER_AGENT)
    prov = OfflineMockProvider(handler=lambda *a: ProviderResponse('{"hypotheses":[]}', 10, 5, Decimal("1.00"), 5))
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'db.sqlite'}")
    Base.metadata.create_all(mgr.engine)
    hunter = MarketHunterService(
        readonly_view=view,
        gateway=AIGateway(provider=prov, budget_cfg=_budget_cfg()),
        run_store=HunterRunStore(tmp_path / "h.sqlite"),
    )
    hunter.run_once(None, dataset_version_id="dsv_lt2", decision_time=cutoff, logical_task_id="biz_task_99", trace_id="trace_1", billing_month="2099-03", session_factory=mgr.session)
    hunter.run_once(None, dataset_version_id="dsv_lt2", decision_time=cutoff, logical_task_id="biz_task_99", trace_id="trace_2", billing_month="2099-03", session_factory=mgr.session)
    assert len(prov.calls) == 1
    mgr.engine.dispose()


def test_r4_reg_05_concurrent_same_run_id_must_not_clobber_winner(tmp_path: Path) -> None:
    """Work Package A2/A4: 两个独立 Hunter 并发相同 run_id，重复请求不得抢先写入 FAILED 报告阻断胜者保存终态。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    for h, c in enumerate(["90000", "90000", "95000"]):
        _ingest_bar(ing, et=t0 + timedelta(hours=h), close=c)
    cutoff = t0 + timedelta(hours=4)
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    svc = DatasetService(version_store=vs, market_store=st)
    svc.freeze_dataset(
        dataset_version_id="dsv_cr", dataset_name="cr", dataset_purpose="r4",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=3),
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r4", actor_role=ActorRole.HUNTER_AGENT)
    store = HunterRunStore(tmp_path / "h.sqlite")
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'db.sqlite'}")
    Base.metadata.create_all(mgr.engine)

    entered = threading.Event()
    release = threading.Event()
    dispatch_count = 0
    lock = threading.Lock()

    def _slow(*a):
        nonlocal dispatch_count
        with lock:
            dispatch_count += 1
        entered.set()
        assert release.wait(timeout=10)
        sig_id = json.loads(a[2])["signals"][0]["signal_id"]
        return ProviderResponse(
            json.dumps({"hypotheses": [{"symbol": "BTCUSDT", "title": "win", "rationale": "r", "evidence_signal_ids": [sig_id], "confidence_label": "LOW"}]}),
            10, 5, Decimal("1.00"), 5,
        )

    errs: list[Exception] = []
    wins: list[str] = []

    def _w1():
        try:
            r = MarketHunterService(
                readonly_view=view, gateway=AIGateway(provider=OfflineMockProvider(handler=_slow), budget_cfg=_budget_cfg()), run_store=store
            ).run_once(None, dataset_version_id="dsv_cr", decision_time=cutoff, run_id="same_run_r4", billing_month="2099-04", session_factory=mgr.session)
            wins.append(r.status)
        except Exception as e:
            errs.append(e)

    def _w2():
        assert entered.wait(timeout=10)
        try:
            r = MarketHunterService(
                readonly_view=view, gateway=AIGateway(provider=OfflineMockProvider(handler=_slow), budget_cfg=_budget_cfg()), run_store=store
            ).run_once(None, dataset_version_id="dsv_cr", decision_time=cutoff, run_id="same_run_r4", billing_month="2099-04", session_factory=mgr.session)
            wins.append(r.status)
        except Exception as e:
            errs.append(e)
        finally:
            release.set()

    t1 = threading.Thread(target=_w1)
    t2 = threading.Thread(target=_w2)
    t1.start()
    t2.start()
    t1.join(timeout=15)
    t2.join(timeout=15)
    assert not t1.is_alive() and not t2.is_alive()
    assert dispatch_count == 1
    saved = store.get_run("same_run_r4")
    assert saved is not None and saved.status == "COMPLETED"
    mgr.engine.dispose()


def test_r4_reg_06_r2_legacy_report_digest_returns_migration_required(tmp_path: Path) -> None:
    """Work Package D3: R2 格式历史报告（无 R3 5 个覆盖默认字段）重开应明确 MIGRATION_REQUIRED。"""
    store = HunterRunStore(tmp_path / "r2_hist.sqlite")
    r2_payload = {
        "run_id": "run_r2_hist",
        "trace_id": "tr_r2",
        "dataset_version_id": "dsv_r2",
        "manifest_digest": "a" * 64,
        "decision_time": "2026-12-01T00:00:00+00:00",
        "status": "NO_ANOMALIES",
        "error_code": None,
        "config_version_id": None,
        "config_hash": None,
        "scanned_symbols": ["BTCUSDT"],
        "skipped_reasons": [],
        "signals": [],
        "hypotheses": [],
        "rejection_reasons": [],
        "ai_usage_id": None,
        "ai_model_tier": None,
        "ai_cost_usd": "0",
        "created_at": "2026-12-01T00:00:00+00:00",
    }
    r2_digest = hashlib.sha256(
        json.dumps(r2_payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    r2_payload["report_content_digest"] = r2_digest
    con = sqlite3.connect(str(store.db_path))
    con.execute(
        "INSERT INTO hunter_runs VALUES (?,?,?,?,?,?,?,?,?)",
        (
            r2_payload["run_id"], r2_payload["trace_id"], r2_payload["dataset_version_id"],
            r2_payload["manifest_digest"], r2_payload["decision_time"], r2_payload["status"],
            r2_digest, json.dumps(r2_payload), r2_payload["created_at"],
        ),
    )
    con.commit()
    con.close()
    with pytest.raises(ValueError, match="MIGRATION_REQUIRED"):
        HunterRunStore(store.db_path).get_run("run_r2_hist")
