"""PHASE 3 Market Hunter 端到端集成测试：只读隔离、零异常省预算、幻觉拒收、失败保留。"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from agents.gateway import AIGateway, OfflineMockProvider, ProviderResponse
from agents.hunter import HunterRunStore, MarketHunterService
from core.config_schema import AIBudgetConfig, load_and_validate_config_dir
from core.database import DatabaseManager
from core.models import Base
from core.security import ActorRole, DataZone, SecurityViolationError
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


def _seed_dataset(tmp_path: Path, closes: list[str], volumes: list[str], funding_rate: str = "0.0001"):
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    for i, (c, v) in enumerate(zip(closes, volumes)):
        et = t0 + timedelta(hours=i)
        cf = Decimal(c)
        ing.ingest_records(
            exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            records=[{
                "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
                "data_type": "ohlcv", "timeframe": "1h", "event_time": et, "open_time": et,
                "close_time": et + timedelta(hours=1), "available_time": et + timedelta(hours=1),
                "received_time": et + timedelta(hours=1, seconds=5), "availability_basis": "OBSERVED_LIVE",
                "data_version": "v1", "is_final": True, "open": cf, "high": cf + Decimal("100"),
                "low": cf - Decimal("100"), "close": cf, "volume": Decimal(v),
            }],
        )
    ft = t0 + timedelta(hours=len(closes) - 1)
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "funding_rate", "timeframe": "8h", "event_time": ft, "available_time": ft,
            "received_time": ft + timedelta(seconds=5), "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1", "is_final": True, "rate_kind": "SETTLED", "funding_rate": Decimal(funding_rate),
        }],
    )
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    uni = AssetUniverseRegistry(tmp_path / "uni.sqlite")
    uni.register_version(
        asset_universe_version_id="uni_p3", universe_name="core", rule_version="r1",
        entries=[AssetUniverseEntry("binance", "perp", "BTCUSDT", "BN:P:BTCUSDT", t0 - timedelta(days=1), None, t0 - timedelta(days=1), "LISTED", "ELIGIBLE", "core", "fix", "r1")],
        created_at=t0, created_by="sys",
    )
    cutoff = t0 + timedelta(hours=len(closes) + 1)
    svc = DatasetService(version_store=vs, market_store=st, universe_registry=uni)
    rec = svc.freeze_dataset(
        dataset_version_id="dsv_p3_hunter", dataset_name="hunter_ds", dataset_purpose="p3_test",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=len(closes)),
        series_specs=[
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h"),
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "funding_rate", "8h"),
        ],
        asset_universe_version_id="uni_p3",
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    return svc, rec, cutoff


def test_hunter_rejects_non_hunter_role_view(tmp_path: Path) -> None:
    svc, _, _ = _seed_dataset(tmp_path, ["90000", "90100", "90200"], ["10", "10", "10"])
    bad_view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="x", actor_role=ActorRole.STRATEGIST_AGENT)
    gw = AIGateway(provider=OfflineMockProvider(), budget_cfg=_budget_cfg())
    store = HunterRunStore(tmp_path / "hunter.sqlite")
    with pytest.raises(SecurityViolationError, match="TD-P3-AUTH"):
        MarketHunterService(readonly_view=bad_view, gateway=gw, run_store=store)


def test_hunter_skips_llm_when_no_anomalies_and_synthesizes_grounded_hypotheses(tmp_path: Path) -> None:
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'p3.sqlite'}")
    Base.metadata.create_all(mgr.engine)
    store = HunterRunStore(tmp_path / "hunter.sqlite")

    # 1) 平稳行情无异常 -> 不调用 LLM，省预算
    svc_calm, _, cutoff_calm = _seed_dataset(tmp_path / "calm", ["90000", "90100", "90200"], ["10", "11", "10"], funding_rate="0.0001")
    calm_view = ReadOnlyResearchDataView(dataset_service=svc_calm, actor_identity="hunter:calm", actor_role=ActorRole.HUNTER_AGENT)
    prov_calm = OfflineMockProvider()
    hunter_calm = MarketHunterService(readonly_view=calm_view, gateway=AIGateway(provider=prov_calm, budget_cfg=_budget_cfg()), run_store=store)
    with mgr.session() as db:
        rep_calm = hunter_calm.run_once(db, dataset_version_id="dsv_p3_hunter", decision_time=cutoff_calm, billing_month="2099-05")
    assert rep_calm.status == "NO_ANOMALIES"
    assert rep_calm.ai_cost_usd == Decimal("0")
    assert len(prov_calm.calls) == 0

    # 2) 跳价 + 放量 + 极端资金费率 -> 调用 high_reasoning，过滤幻觉标的，保留真实引用假设
    svc_anom, rec_anom, cutoff_anom = _seed_dataset(tmp_path / "anom", ["90000", "90000", "95000"], ["10", "10", "50"], funding_rate="0.0010")
    anom_view = ReadOnlyResearchDataView(dataset_service=svc_anom, actor_identity="hunter:anom", actor_role=ActorRole.HUNTER_AGENT)

    def _mock_llm(model_tier: str, sys_p: str, user_p: str, max_t: int) -> ProviderResponse:
        data = json.loads(user_p)
        sig_id = data["signals"][0]["signal_id"]
        body = {
            "hypotheses": [
                {
                    "symbol": "BTCUSDT",
                    "title": "BTC 放量突破与高费率拥挤",
                    "rationale": "单根涨幅超 3% 且成交量放大 5x，费率升至 10bps。",
                    "evidence_signal_ids": [sig_id],
                    "confidence_label": "MEDIUM",
                },
                {
                    "symbol": "DOGEUSDT",  # 不在资产池中 -> 必须被拒绝
                    "title": "幻觉标的",
                    "rationale": "hallucinated",
                    "evidence_signal_ids": [sig_id],
                    "confidence_label": "HIGH",
                },
            ]
        }
        return ProviderResponse(json.dumps(body, ensure_ascii=False), 120, 60, Decimal("0.08"), 12)

    hunter_anom = MarketHunterService(
        readonly_view=anom_view,
        gateway=AIGateway(provider=OfflineMockProvider(handler=_mock_llm), budget_cfg=_budget_cfg()),
        run_store=store,
    )
    with mgr.session() as db:
        rep_anom = hunter_anom.run_once(db, dataset_version_id="dsv_p3_hunter", decision_time=cutoff_anom, billing_month="2099-05")
    assert rep_anom.status == "COMPLETED"
    assert rep_anom.ai_model_tier == "high_reasoning"
    assert rep_anom.ai_cost_usd == Decimal("0.08000000")
    assert {s.anomaly_type for s in rep_anom.signals} == {"PRICE_JUMP", "VOLUME_SURGE", "FUNDING_EXTREME"}
    assert len(rep_anom.hypotheses) == 1
    assert rep_anom.hypotheses[0].symbol == "BTCUSDT"
    assert rep_anom.hypotheses[0].manifest_digest == rec_anom.manifest_digest
    assert "hyp[1]:unknown_symbol:DOGEUSDT" in rep_anom.rejection_reasons

    # 持久化核验：无信号与成功记录均已保留
    saved = store.list_runs(dataset_version_id="dsv_p3_hunter")
    assert len(saved) == 2
    mgr.engine.dispose()
