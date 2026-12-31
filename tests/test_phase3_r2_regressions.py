"""PHASE 3 R2 前置失败回归测试（针对 d9d90d8 基线）。"""

from __future__ import annotations

import json
import sqlite3
import threading
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from agents.budget import AIBudgetService
from agents.gateway import (
    AIGateway,
    DuplicateIdempotentCallError,
    OfflineMockProvider,
    ProviderFailedBeforeDispatchError,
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
    AssetUniverseEntry,
    AssetUniverseRegistry,
    DataQualification,
    DatasetSeriesSpec,
    DatasetService,
    DatasetVersionStore,
    ReadOnlyResearchDataView,
)
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode


def _budget_cfg(*, monthly: str = "50.00") -> AIBudgetConfig:
    return AIBudgetConfig(
        monthly_budget_usd=Decimal(monthly),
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


def _ingest(ing: MarketIngestionService, *, market_type: str, symbol: str, tf: str, et: datetime, close: str, volume: str = "10") -> None:
    cf = Decimal(close)
    delta = timedelta(hours=1) if tf == "1h" else timedelta(hours=2)
    ing.ingest_records(
        exchange="binance", market_type=market_type, symbol=symbol, data_type="ohlcv", timeframe=tf,
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": market_type, "symbol": symbol,
            "data_type": "ohlcv", "timeframe": tf, "event_time": et, "open_time": et,
            "close_time": et + delta, "available_time": et + delta,
            "received_time": et + delta + timedelta(seconds=5), "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1", "is_final": True, "open": cf, "high": cf + Decimal("50"),
            "low": cf - Decimal("50"), "close": cf, "volume": Decimal(volume),
        }],
    )


def test_r2_reg_01_released_idempotency_key_must_be_rejected(tmp_path: Path) -> None:
    """MH-R2-02: 已 RELEASED 的相同 idempotency_key 再次调用必须被拒绝，不得直接复用。"""
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'rel.sqlite'}")
    Base.metadata.create_all(mgr.engine)
    cfg = _budget_cfg()

    def _pre_fail(*a):
        raise ProviderFailedBeforeDispatchError("not_sent")

    gw1 = AIGateway(provider=OfflineMockProvider(handler=_pre_fail), budget_cfg=cfg)
    with pytest.raises(ProviderFailedBeforeDispatchError):
        gw1.call_with_isolated_tx(
            mgr.session, task_type="simple_task", trace_id="tr_rel_1",
            system_prompt="s", user_prompt="u", estimated_cost_usd=Decimal("5.00"),
            billing_month="2099-10", idempotency_key="idem_rel_1",
        )

    prov2 = OfflineMockProvider()
    gw2 = AIGateway(provider=prov2, budget_cfg=cfg)
    with pytest.raises(DuplicateIdempotentCallError):
        gw2.call_with_isolated_tx(
            mgr.session, task_type="simple_task", trace_id="tr_rel_2",
            system_prompt="s", user_prompt="u", estimated_cost_usd=Decimal("5.00"),
            billing_month="2099-10", idempotency_key="idem_rel_1",
        )
    assert len(prov2.calls) == 0
    mgr.engine.dispose()


def test_r2_reg_02_unclassified_provider_exception_must_keep_budget_reserved(tmp_path: Path) -> None:
    """MH-R2-05: Provider 抛出未分类异常（如 TimeoutError），必须标记 BILLING_UNKNOWN 保留预占。"""
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'unk.sqlite'}")
    Base.metadata.create_all(mgr.engine)
    cfg = _budget_cfg()

    def _timeout(*a):
        raise TimeoutError("network_read_timeout_after_send")

    gw = AIGateway(provider=OfflineMockProvider(handler=_timeout), budget_cfg=cfg)
    with pytest.raises(TimeoutError):
        gw.call_with_isolated_tx(
            mgr.session, task_type="simple_task", trace_id="tr_to",
            system_prompt="s", user_prompt="u", estimated_cost_usd=Decimal("10.00"),
            billing_month="2099-10", idempotency_key="idem_to_1",
        )
    with mgr.session() as db:
        st = AIBudgetService.get_status(db, cfg, "2099-10")
        assert st.reserved_usd == Decimal("10.00000000")
        res = AIBudgetService.get_reservation_by_idempotency_key(db, "idem_to_1")
        assert res is not None and res.status == "BILLING_UNKNOWN"
    mgr.engine.dispose()


def test_r2_reg_03_non_consecutive_two_bars_must_return_insufficient_data(tmp_path: Path) -> None:
    """MH-R1-07: 两根非连续 1h K线、无 Funding 时，不得返回普通 NO_ANOMALIES。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    _ingest(ing, market_type="perp", symbol="BTCUSDT", tf="1h", et=t0, close="90000")
    _ingest(ing, market_type="perp", symbol="BTCUSDT", tf="1h", et=t0 + timedelta(hours=2), close="95000")
    cutoff = t0 + timedelta(hours=4)
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    svc = DatasetService(version_store=vs, market_store=st)
    svc.freeze_dataset(
        dataset_version_id="dsv_gap2", dataset_name="g", dataset_purpose="r2",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=3),
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r2", actor_role=ActorRole.HUNTER_AGENT)
    res = DeterministicAnomalyScanner().scan(view, dataset_version_id="dsv_gap2", decision_time=cutoff)
    assert res.insufficient_data is True


def test_r2_reg_04_effective_cutoff_must_be_capped_by_manifest_cutoff(tmp_path: Path) -> None:
    """MH-R2-06: decision_time 晚于 manifest.research_as_of/data_cutoff 时，effective_cutoff 必须取 min。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    for h, c in enumerate(["90000", "90000", "95000"]):
        _ingest(ing, market_type="perp", symbol="BTCUSDT", tf="1h", et=t0 + timedelta(hours=h), close=c)
    manifest_cutoff = t0 + timedelta(hours=4)
    later_decision = t0 + timedelta(hours=10)
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    svc = DatasetService(version_store=vs, market_store=st)
    svc.freeze_dataset(
        dataset_version_id="dsv_cap", dataset_name="c", dataset_purpose="r2",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=manifest_cutoff, data_cutoff=manifest_cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=3),
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r2", actor_role=ActorRole.HUNTER_AGENT)
    res = DeterministicAnomalyScanner().scan(view, dataset_version_id="dsv_cap", decision_time=later_decision)
    assert res.signals[0].effective_cutoff == manifest_cutoff


def test_r2_reg_05_mixed_market_type_evidence_must_be_rejected(tmp_path: Path) -> None:
    """MH-R2-08: 同一 symbol 不同 market_type (spot + perp) 证据混用在一个假设中必须拒绝。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    for h, c in enumerate(["90000", "90000", "95000"]):
        _ingest(ing, market_type="spot", symbol="BTCUSDT", tf="1h", et=t0 + timedelta(hours=h), close=c)
        _ingest(ing, market_type="perp", symbol="BTCUSDT", tf="1h", et=t0 + timedelta(hours=h), close=c)
    cutoff = t0 + timedelta(hours=4)
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    svc = DatasetService(version_store=vs, market_store=st)
    svc.freeze_dataset(
        dataset_version_id="dsv_mm", dataset_name="mm", dataset_purpose="r2",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=3),
        series_specs=[
            DatasetSeriesSpec("binance", "spot", "BTCUSDT", "ohlcv", "1h"),
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h"),
        ],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r2", actor_role=ActorRole.HUNTER_AGENT)

    def _mix_llm(mt, sp, up, mx):
        sigs = json.loads(up)["signals"]
        spot_sig = [s for s in sigs if s["market_type"] == "spot"][0]["signal_id"]
        perp_sig = [s for s in sigs if s["market_type"] == "perp"][0]["signal_id"]
        return ProviderResponse(
            json.dumps({
                "hypotheses": [{
                    "symbol": "BTCUSDT",
                    "title": "混合市场证据",
                    "rationale": "混用 spot 与 perp 信号",
                    "evidence_signal_ids": [spot_sig, perp_sig],
                    "confidence_label": "MEDIUM",
                }]
            }),
            40, 20, Decimal("0.01"), 5,
        )

    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'db.sqlite'}")
    Base.metadata.create_all(mgr.engine)
    hunter = MarketHunterService(
        readonly_view=view,
        gateway=AIGateway(provider=OfflineMockProvider(handler=_mix_llm), budget_cfg=_budget_cfg()),
        run_store=HunterRunStore(tmp_path / "h.sqlite"),
    )
    with mgr.session() as db:
        rep = hunter.run_once(db, dataset_version_id="dsv_mm", decision_time=cutoff, billing_month="2099-10")
    assert rep.hypotheses == ()
    assert rep.status == "REJECTED"
    mgr.engine.dispose()


def test_r2_reg_06_legacy_hunter_db_missing_digest_column_requires_migration(tmp_path: Path) -> None:
    """MH-R2-10: 旧版 SQLite hunter_runs 缺少 report_content_digest 列必须明确 MIGRATION_REQUIRED 且不清库。"""
    db_path = tmp_path / "legacy_hunter.sqlite"
    con = sqlite3.connect(str(db_path))
    con.execute(
        """
        CREATE TABLE hunter_runs (
            run_id TEXT PRIMARY KEY,
            trace_id TEXT NOT NULL,
            dataset_version_id TEXT NOT NULL,
            manifest_digest TEXT NOT NULL,
            decision_time TEXT NOT NULL,
            status TEXT NOT NULL,
            report_json TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
        """
    )
    con.execute(
        "INSERT INTO hunter_runs VALUES ('r1','t1','d1','m1','2026-12-01T00:00:00+00:00','NO_ANOMALIES','{}','2026-12-01T00:00:00+00:00')"
    )
    con.commit()
    con.close()

    with pytest.raises(ValueError, match="MIGRATION_REQUIRED"):
        HunterRunStore(db_path)

    con2 = sqlite3.connect(str(db_path))
    assert con2.execute("SELECT COUNT(*) FROM hunter_runs").fetchone()[0] == 1
    con2.close()
