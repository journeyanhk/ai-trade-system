"""PHASE 3 R1 前置失败回归测试（针对 4eb0327 基线）。"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from agents.gateway import AIGateway, OfflineMockProvider, ProviderResponse
from agents.hunter import HunterRunStore, MarketHunterService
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


def _ingest_bar(ing: MarketIngestionService, *, market_type: str, symbol: str, et: datetime, close: str, volume: str = "10") -> None:
    cf = Decimal(close)
    ing.ingest_records(
        exchange="binance", market_type=market_type, symbol=symbol, data_type="ohlcv", timeframe="1h",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": market_type, "symbol": symbol,
            "data_type": "ohlcv", "timeframe": "1h", "event_time": et, "open_time": et,
            "close_time": et + timedelta(hours=1), "available_time": et + timedelta(hours=1),
            "received_time": et + timedelta(hours=1, seconds=5), "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1", "is_final": True, "open": cf, "high": cf + Decimal("50"),
            "low": cf - Decimal("50"), "close": cf, "volume": Decimal(volume),
        }],
    )


def test_r1_reg_01_spot_and_perp_same_symbol_must_not_mix(tmp_path: Path) -> None:
    """MH-R1-01/02: 同 symbol 的 Spot (50000) 与 Perp (60000) 各自平稳，严禁混合触发虚假 PRICE_JUMP。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    for h in range(3):
        et = t0 + timedelta(hours=h)
        _ingest_bar(ing, market_type="spot", symbol="BTCUSDT", et=et, close="50000", volume="10")
        _ingest_bar(ing, market_type="perp", symbol="BTCUSDT", et=et, close="60000", volume="100")

    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    cutoff = t0 + timedelta(hours=4)
    svc = DatasetService(version_store=vs, market_store=st)
    svc.freeze_dataset(
        dataset_version_id="dsv_mix", dataset_name="mix", dataset_purpose="r1",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=3),
        series_specs=[
            DatasetSeriesSpec("binance", "spot", "BTCUSDT", "ohlcv", "1h"),
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h"),
        ],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r1", actor_role=ActorRole.HUNTER_AGENT)
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'db.sqlite'}")
    Base.metadata.create_all(mgr.engine)
    hunter = MarketHunterService(
        readonly_view=view,
        gateway=AIGateway(provider=OfflineMockProvider(), budget_cfg=_budget_cfg()),
        run_store=HunterRunStore(tmp_path / "h.sqlite"),
    )
    with mgr.session() as db:
        rep = hunter.run_once(db, dataset_version_id="dsv_mix", decision_time=cutoff, billing_month="2099-06")
    assert rep.signals == ()
    assert rep.status in {"NO_ANOMALIES", "QUALITY_REJECTED"}
    mgr.engine.dispose()


def test_r1_reg_02_missing_time_slot_must_not_trigger_single_bar_price_jump(tmp_path: Path) -> None:
    """MH-R1-05: 00:00 与 02:00 之间缺失 01:00 时槽，严禁直接按单周期 PRICE_JUMP 计算。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    _ingest_bar(ing, market_type="perp", symbol="BTCUSDT", et=t0, close="90000")
    _ingest_bar(ing, market_type="perp", symbol="BTCUSDT", et=t0 + timedelta(hours=2), close="95000")

    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    cutoff = t0 + timedelta(hours=4)
    svc = DatasetService(version_store=vs, market_store=st)
    svc.freeze_dataset(
        dataset_version_id="dsv_gap", dataset_name="gap", dataset_purpose="r1",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=3),
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r1", actor_role=ActorRole.HUNTER_AGENT)
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'db.sqlite'}")
    Base.metadata.create_all(mgr.engine)
    hunter = MarketHunterService(
        readonly_view=view,
        gateway=AIGateway(provider=OfflineMockProvider(), budget_cfg=_budget_cfg()),
        run_store=HunterRunStore(tmp_path / "h.sqlite"),
    )
    with mgr.session() as db:
        rep = hunter.run_once(db, dataset_version_id="dsv_gap", decision_time=cutoff, billing_month="2099-06")
    assert all(s.anomaly_type != "PRICE_JUMP" for s in rep.signals)
    mgr.engine.dispose()


def test_r1_reg_03_cross_asset_evidence_spoofing_rejected(tmp_path: Path) -> None:
    """MH-R1-13: BTC 真实异常、ETH 无异常，AI 用 BTC signal_id 生成 ETH 假设必须被拒绝。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    for h, (bc, ec) in enumerate([("90000", "3000"), ("90000", "3000"), ("95000", "3010")]):
        et = t0 + timedelta(hours=h)
        _ingest_bar(ing, market_type="perp", symbol="BTCUSDT", et=et, close=bc)
        _ingest_bar(ing, market_type="perp", symbol="ETHUSDT", et=et, close=ec)

    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    uni = AssetUniverseRegistry(tmp_path / "uni.sqlite")
    uni.register_version(
        asset_universe_version_id="uni_2", universe_name="c", rule_version="r1",
        entries=[
            AssetUniverseEntry("binance", "perp", "BTCUSDT", "BN:P:BTCUSDT", t0 - timedelta(days=1), None, t0 - timedelta(days=1), "LISTED", "ELIGIBLE", "core", "fix", "r1"),
            AssetUniverseEntry("binance", "perp", "ETHUSDT", "BN:P:ETHUSDT", t0 - timedelta(days=1), None, t0 - timedelta(days=1), "LISTED", "ELIGIBLE", "core", "fix", "r1"),
        ],
        created_at=t0, created_by="sys",
    )
    cutoff = t0 + timedelta(hours=4)
    svc = DatasetService(version_store=vs, market_store=st, universe_registry=uni)
    svc.freeze_dataset(
        dataset_version_id="dsv_xasset", dataset_name="xa", dataset_purpose="r1",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=3),
        series_specs=[
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h"),
            DatasetSeriesSpec("binance", "perp", "ETHUSDT", "ohlcv", "1h"),
        ],
        asset_universe_version_id="uni_2",
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r1", actor_role=ActorRole.HUNTER_AGENT)

    def _spoof(model_tier: str, sp: str, up: str, mt: int) -> ProviderResponse:
        btc_sig = [s for s in json.loads(up)["signals"] if s["symbol"] == "BTCUSDT"][0]["signal_id"]
        return ProviderResponse(
            json.dumps({
                "hypotheses": [{
                    "symbol": "ETHUSDT",
                    "title": "ETH 假证据",
                    "rationale": "用 BTC 异常冒充 ETH",
                    "evidence_signal_ids": [btc_sig],
                    "confidence_label": "HIGH",
                }]
            }),
            50, 20, Decimal("0.01"), 5,
        )

    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'db.sqlite'}")
    Base.metadata.create_all(mgr.engine)
    hunter = MarketHunterService(
        readonly_view=view,
        gateway=AIGateway(provider=OfflineMockProvider(handler=_spoof), budget_cfg=_budget_cfg()),
        run_store=HunterRunStore(tmp_path / "h.sqlite"),
    )
    with mgr.session() as db:
        rep = hunter.run_once(db, dataset_version_id="dsv_xasset", decision_time=cutoff, billing_month="2099-06")
    assert rep.hypotheses == ()
    assert rep.status == "REJECTED"
    mgr.engine.dispose()


def test_r1_reg_04_sqlite_tampered_report_must_be_detected_on_reopen(tmp_path: Path) -> None:
    """MH-R1-27: SQLite 中 hunter_runs 报告正文被人工篡改后，重开读取必须检出完整性不一致。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    _ingest_bar(ing, market_type="perp", symbol="BTCUSDT", et=t0, close="90000")
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    cutoff = t0 + timedelta(hours=2)
    svc = DatasetService(version_store=vs, market_store=st)
    svc.freeze_dataset(
        dataset_version_id="dsv_tmp", dataset_name="tmp", dataset_purpose="r1",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=1),
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    store = HunterRunStore(tmp_path / "h.sqlite")
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r1", actor_role=ActorRole.HUNTER_AGENT)
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'db.sqlite'}")
    Base.metadata.create_all(mgr.engine)
    hunter = MarketHunterService(
        readonly_view=view,
        gateway=AIGateway(provider=OfflineMockProvider(), budget_cfg=_budget_cfg()),
        run_store=store,
    )
    with mgr.session() as db:
        rep = hunter.run_once(db, dataset_version_id="dsv_tmp", decision_time=cutoff, billing_month="2099-06")
    con = sqlite3.connect(str(store.db_path))
    con.execute("UPDATE hunter_runs SET report_json = replace(report_json, 'NO_ANOMALIES', 'COMPLETED') WHERE run_id = ?", [rep.run_id])
    con.commit()
    con.close()
    with pytest.raises(ValueError):
        HunterRunStore(store.db_path).get_run(rep.run_id)
    mgr.engine.dispose()
