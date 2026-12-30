"""PHASE 3 R1 专项综合验收测试（覆盖 MH-R1-03..30 核心判别性场景与全新解释器复现）。"""

from __future__ import annotations

import json
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from agents.budget import AIBudgetService, AIBudgetStateError
from agents.gateway import (
    AIGateway,
    DuplicateIdempotentCallError,
    OfflineMockProvider,
    ProviderBillingUnknownError,
    ProviderResponse,
)
from agents.hunter import DeterministicAnomalyScanner, HunterRunStore, MarketHunterService
from core.config_schema import AIBudgetConfig, load_and_validate_config_dir
from core.database import DatabaseManager
from core.models import Base
from core.security import ActorRole, DataZone
from data.aggregation.engine import AggregationService
from data.collectors.base import initialize_trusted_data_store
from data.collectors.ingestion import MarketIngestionService
from data.datasets import (
    AssetUniverseEntry,
    AssetUniverseRegistry,
    DataQualification,
    DatasetOriginType,
    DatasetSeriesSpec,
    DatasetService,
    DatasetVersionStore,
    ReadOnlyResearchDataView,
)
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode


def _budget_cfg(*, monthly: str = "50.00", max_calls: int = 10) -> AIBudgetConfig:
    return AIBudgetConfig(
        monthly_budget_usd=Decimal(monthly),
        warning_threshold_ratio=Decimal("0.80"),
        hard_stop_threshold_ratio=Decimal("1.00"),
        max_calls_per_task=max_calls,
        allow_ai_budget_auto_increase=False,
        model_routing={
            "simple_task": "low_cost_fast",
            "complex_research": "high_reasoning",
            "independent_verification": "strict_reasoning",
        },
    )


def _ingest(ing: MarketIngestionService, *, market_type: str, symbol: str, tf: str, et: datetime, close: str, volume: str = "10", rx: datetime | None = None) -> None:
    cf = Decimal(close)
    delta = timedelta(hours=4) if tf == "4h" else timedelta(hours=1)
    ing.ingest_records(
        exchange="binance", market_type=market_type, symbol=symbol, data_type="ohlcv", timeframe=tf,
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": market_type, "symbol": symbol,
            "data_type": "ohlcv", "timeframe": tf, "event_time": et, "open_time": et,
            "close_time": et + delta, "available_time": et + delta,
            "received_time": rx or (et + delta + timedelta(seconds=5)), "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1", "is_final": True, "open": cf, "high": cf + Decimal("50"),
            "low": cf - Decimal("50"), "close": cf, "volume": Decimal(volume),
        }],
    )


def test_mh_r1_03_04_origin_isolation_and_spot_only_universe(tmp_path: Path) -> None:
    """MH-R1-03/04: 资产池仅 Spot 合格时忽略 Perp；原生 4h 与派生 4h 按 origin_type 严格隔离。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    agg = AggregationService(st, clock_fn=lambda: t0 + timedelta(hours=8, seconds=20))
    for h in range(8):
        _ingest(ing, market_type="spot", symbol="BTCUSDT", tf="1h", et=t0 + timedelta(hours=h), close="50000")
        _ingest(ing, market_type="perp", symbol="BTCUSDT", tf="1h", et=t0 + timedelta(hours=h), close="90000")
    for h in (0, 4):
        _ingest(ing, market_type="spot", symbol="BTCUSDT", tf="4h", et=t0 + timedelta(hours=h), close="50000")
    agg.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=t0 + timedelta(hours=8, seconds=10), actor_role=ActorRole.SYSTEM_CORE,
        start_time=t0, end_time=t0 + timedelta(hours=8), strict=True,
    )
    uni = AssetUniverseRegistry(tmp_path / "uni.sqlite")
    uni.register_version(
        asset_universe_version_id="uni_spot_only", universe_name="s", rule_version="r1",
        entries=[AssetUniverseEntry("binance", "spot", "BTCUSDT", "BN:S:BTCUSDT", t0 - timedelta(days=1), None, t0 - timedelta(days=1), "LISTED", "ELIGIBLE", "core", "fix", "r1")],
        created_at=t0, created_by="sys",
    )
    cutoff = t0 + timedelta(hours=9)
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    svc = DatasetService(version_store=vs, market_store=st, derived_store=agg.derived_store, universe_registry=uni)
    svc.freeze_dataset(
        dataset_version_id="dsv_iso", dataset_name="iso", dataset_purpose="r1",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=8),
        series_specs=[
            DatasetSeriesSpec("binance", "spot", "BTCUSDT", "ohlcv", "4h"),
            DatasetSeriesSpec("binance", "spot", "BTCUSDT", "ohlcv", "4h", origin_type=DatasetOriginType.DERIVED_AGGREGATION, source_timeframe="1h", aggregation_algorithm_version=agg.algorithm_version),
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h"),
        ],
        asset_universe_version_id="uni_spot_only",
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r1", actor_role=ActorRole.HUNTER_AGENT)
    res = DeterministicAnomalyScanner().scan(view, dataset_version_id="dsv_iso", decision_time=cutoff, timeframe="4h")
    assert res.signals == ()
    assert res.evaluated_series_count == 2  # 原生 4h 与派生 4h 各自独立评估


def test_mh_r1_11_12_indicative_ignored_and_non_8h_flagged(tmp_path: Path) -> None:
    """MH-R1-11/12: INDICATIVE 不得作为 SETTLED，非 8h Funding 明确记录未支持原因。"""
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
            "data_version": "v1", "is_final": True, "rate_kind": "INDICATIVE", "funding_rate": Decimal("0.01"),
        }],
    )
    cutoff = t0 + timedelta(hours=1)
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    svc = DatasetService(version_store=vs, market_store=st)
    svc.freeze_dataset(
        dataset_version_id="dsv_ind", dataset_name="ind", dataset_purpose="r1",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=cutoff,
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "funding_rate", "8h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r1", actor_role=ActorRole.HUNTER_AGENT)
    res_ind = DeterministicAnomalyScanner().scan(view, dataset_version_id="dsv_ind", decision_time=cutoff, funding_timeframe="8h")
    assert res_ind.signals == ()
    assert res_ind.insufficient_data is True

    res_4h = DeterministicAnomalyScanner().scan(view, dataset_version_id="dsv_ind", decision_time=cutoff, funding_timeframe="4h")
    assert "funding_unsupported_timeframe:4h" in res_4h.skipped_reasons


def test_mh_r1_14_15_16_17_18_28_failures_preserved_and_no_overwrite(tmp_path: Path) -> None:
    """MH-R1-14/15/16/17/18/28: 非法类型/禁止交易字段/Provider失败/预算耗尽均持久化失败报告，且禁止同 run_id 覆盖。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    for h, c in enumerate(["90000", "90000", "95000"]):
        _ingest(ing, market_type="perp", symbol="BTCUSDT", tf="1h", et=t0 + timedelta(hours=h), close=c)
    cutoff = t0 + timedelta(hours=4)
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    svc = DatasetService(version_store=vs, market_store=st)
    svc.freeze_dataset(
        dataset_version_id="dsv_fail", dataset_name="fail", dataset_purpose="r1",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=3),
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r1", actor_role=ActorRole.HUNTER_AGENT)
    store = HunterRunStore(tmp_path / "h.sqlite")
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'db.sqlite'}")
    Base.metadata.create_all(mgr.engine)

    # 1) 非法 JSON 类型（evidence_signal_ids 为整数）
    bad_schema_gw = AIGateway(
        provider=OfflineMockProvider(handler=lambda *a: ProviderResponse('{"hypotheses":[{"symbol":"BTCUSDT","title":"t","rationale":"r","evidence_signal_ids":123,"confidence_label":"LOW"}]}', 10, 10, Decimal("0.01"), 1)),
        budget_cfg=_budget_cfg(),
    )
    h1 = MarketHunterService(readonly_view=view, gateway=bad_schema_gw, run_store=store)
    with mgr.session() as db:
        r_bad = h1.run_once(db, dataset_version_id="dsv_fail", decision_time=cutoff, billing_month="2099-07", run_id="run_fixed_1")
    assert r_bad.status == "FAILED" and r_bad.error_code == "INVALID_AI_OUTPUT"

    # 同 run_id 禁止覆盖
    with pytest.raises(ValueError, match="禁止覆盖"):
        store.save_run(r_bad)

    # 2) 禁止交易字段 leverage
    forb_gw = AIGateway(
        provider=OfflineMockProvider(handler=lambda *a: ProviderResponse('{"hypotheses":[{"symbol":"BTCUSDT","title":"t","rationale":"r","evidence_signal_ids":["sig_x"],"confidence_label":"LOW","leverage":3}]}', 10, 10, Decimal("0.01"), 1)),
        budget_cfg=_budget_cfg(),
    )
    with mgr.session() as db:
        r_forb = MarketHunterService(readonly_view=view, gateway=forb_gw, run_store=store).run_once(db, dataset_version_id="dsv_fail", decision_time=cutoff, billing_month="2099-07")
    assert r_forb.status == "FAILED" and r_forb.error_code == "INVALID_AI_OUTPUT"

    # 3) Provider 失败保留记录
    def _prov_fail(*a):
        raise RuntimeError("boom_provider")

    with mgr.session() as db:
        r_pf = MarketHunterService(readonly_view=view, gateway=AIGateway(provider=OfflineMockProvider(handler=_prov_fail), budget_cfg=_budget_cfg()), run_store=store).run_once(db, dataset_version_id="dsv_fail", decision_time=cutoff, billing_month="2099-07")
    assert r_pf.status == "FAILED" and r_pf.error_code == "PROVIDER_ERROR"

    # 4) 预算耗尽不调用 Provider 且保留记录
    prov_tiny = OfflineMockProvider()
    with mgr.session() as db:
        r_bud = MarketHunterService(readonly_view=view, gateway=AIGateway(provider=prov_tiny, budget_cfg=_budget_cfg(monthly="0.01")), run_store=store).run_once(db, dataset_version_id="dsv_fail", decision_time=cutoff, billing_month="2099-08", estimated_cost_usd=Decimal("1.00"))
    assert r_bud.status == "FAILED" and r_bud.error_code == "BUDGET_EXHAUSTED"
    assert len(prov_tiny.calls) == 0
    mgr.engine.dispose()


def test_mh_r1_22_23_25_gateway_isolated_tx_billing_unknown_and_idempotency(tmp_path: Path) -> None:
    """MH-R1-22/23/25: 调用方回滚后费用仍在、BILLING_UNKNOWN 不释放、同 idempotency_key 禁止重复调用。"""
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'gw_iso.sqlite'}")
    Base.metadata.create_all(mgr.engine)
    cfg = _budget_cfg(monthly="50.00")

    # 1) 独立三段式事务 + 调用方回滚不丢费用
    gw = AIGateway(provider=OfflineMockProvider(default_cost_usd=Decimal("12.00")), budget_cfg=cfg)
    with pytest.raises(RuntimeError, match="caller_rollback"):
        with mgr.session() as caller_db:
            gw.call_with_isolated_tx(
                mgr.session,
                task_type="simple_task", trace_id="tr_iso",
                system_prompt="s", user_prompt="u", estimated_cost_usd=Decimal("12.00"),
                billing_month="2099-09", idempotency_key="idem_key_1",
            )
            raise RuntimeError("caller_rollback")
    with mgr.session() as db:
        st = AIBudgetService.get_status(db, cfg, "2099-09")
        assert st.spent_usd == Decimal("12.00000000")

    # 2) 重复 idempotency_key 拒绝重复计费调用
    with pytest.raises(DuplicateIdempotentCallError):
        gw.call_with_isolated_tx(
            mgr.session,
            task_type="simple_task", trace_id="tr_iso_2",
            system_prompt="s", user_prompt="u", estimated_cost_usd=Decimal("12.00"),
            billing_month="2099-09", idempotency_key="idem_key_1",
        )

    # 3) BILLING_UNKNOWN 不释放预占额度
    def _unk(*a):
        raise ProviderBillingUnknownError("timeout_after_send")

    gw_unk = AIGateway(provider=OfflineMockProvider(handler=_unk), budget_cfg=cfg)
    with pytest.raises(ProviderBillingUnknownError):
        gw_unk.call_with_isolated_tx(
            mgr.session,
            task_type="simple_task", trace_id="tr_unk",
            system_prompt="s", user_prompt="u", estimated_cost_usd=Decimal("10.00"),
            billing_month="2099-09", idempotency_key="idem_unk_1",
        )
    with mgr.session() as db:
        st2 = AIBudgetService.get_status(db, cfg, "2099-09")
        assert st2.reserved_usd == Decimal("10.00000000")
        assert st2.remaining_usd == Decimal("28.00000000")
        res = AIBudgetService.get_reservation_by_idempotency_key(db, "idem_unk_1")
        assert res is not None and res.status == "BILLING_UNKNOWN"
        with pytest.raises(AIBudgetStateError, match="BILLING_UNKNOWN"):
            AIBudgetService.release_reservation(db, budget_cfg=cfg, reservation_id=res.reservation_id)
    mgr.engine.dispose()


def test_mh_r1_26_29_30_baseline_revision_future_isolation_and_fresh_interpreter(tmp_path: Path) -> None:
    """MH-R1-26/29/30: 修订历史基准改变证据摘要、未来数据不影响过去检测、全新 Python 解释器复现一致。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    _ingest(ing, market_type="perp", symbol="BTCUSDT", tf="1h", et=t0 + timedelta(hours=0), close="90000")
    _ingest(ing, market_type="perp", symbol="BTCUSDT", tf="1h", et=t0 + timedelta(hours=1), close="90000")
    _ingest(ing, market_type="perp", symbol="BTCUSDT", tf="1h", et=t0 + timedelta(hours=2), close="95000")

    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    svc = DatasetService(version_store=vs, market_store=st)
    cutoff1 = t0 + timedelta(hours=4)
    svc.freeze_dataset(
        dataset_version_id="dsv_v1", dataset_name="v1", dataset_purpose="r1",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff1, data_cutoff=cutoff1,
        window_start=t0, window_end=t0 + timedelta(hours=3),
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r1", actor_role=ActorRole.HUNTER_AGENT)
    r1 = DeterministicAnomalyScanner().scan(view, dataset_version_id="dsv_v1", decision_time=cutoff1)
    assert len(r1.signals) == 1

    # 修订历史基准 bar 1 (90000 -> 90500)，当前 bar 2 (95000) 不变 -> input_evidence_digest 与 signal_id 必须不同
    _ingest(ing, market_type="perp", symbol="BTCUSDT", tf="1h", et=t0 + timedelta(hours=1), close="90500", rx=cutoff1 + timedelta(seconds=10))
    cutoff2 = cutoff1 + timedelta(minutes=1)
    svc.freeze_dataset(
        dataset_version_id="dsv_v2", dataset_name="v2", dataset_purpose="r1",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff2, data_cutoff=cutoff2,
        window_start=t0, window_end=t0 + timedelta(hours=3),
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    r2 = DeterministicAnomalyScanner().scan(view, dataset_version_id="dsv_v2", decision_time=cutoff2)
    assert len(r2.signals) == 1
    assert r1.signals[0].input_evidence_digest != r2.signals[0].input_evidence_digest
    assert r1.signals[0].signal_id != r2.signals[0].signal_id

    # 全新 Python 解释器复现 dsv_v1
    sub = f"""
import json
from datetime import datetime
from pathlib import Path
from core.security import ActorRole
from agents.hunter import DeterministicAnomalyScanner
from data.datasets import DatasetService, DatasetVersionStore, ReadOnlyResearchDataView
from data.storage.duckdb_store import DuckDBParquetStore

st = DuckDBParquetStore(Path({str(st.duckdb_path)!r}), Path({str(st.parquet_root)!r}))
vs = DatasetVersionStore(Path({str(vs.db_path)!r}))
svc = DatasetService(version_store=vs, market_store=st)
view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity='hunter:sub', actor_role=ActorRole.HUNTER_AGENT)
res = DeterministicAnomalyScanner().scan(view, dataset_version_id='dsv_v1', decision_time=datetime.fromisoformat({cutoff1.isoformat()!r}))
s = res.signals[0]
print(json.dumps({{
    'manifest_digest': res.manifest_digest,
    'signal_id': s.signal_id,
    'anomaly_type': s.anomaly_type,
    'input_evidence_digest': s.input_evidence_digest,
    'threshold_config_digest': s.threshold_config_digest,
}}))
"""
    p = subprocess.run([sys.executable, "-c", sub], capture_output=True, text=True, check=True)
    out = json.loads(p.stdout.strip())
    assert out == {
        "manifest_digest": r1.manifest_digest,
        "signal_id": r1.signals[0].signal_id,
        "anomaly_type": r1.signals[0].anomaly_type,
        "input_evidence_digest": r1.signals[0].input_evidence_digest,
        "threshold_config_digest": r1.signals[0].threshold_config_digest,
    }
