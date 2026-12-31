"""PHASE 3 R2 专项验收测试（MH-R2-01..12 及 MH-R1-02/04/14/22/30 补强）。"""

from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
import threading
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from agents.budget import AIBudgetConflictError, AIBudgetService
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


def _ingest(ing: MarketIngestionService, *, market_type: str, symbol: str, et: datetime, close: str, volume: str = "10") -> None:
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


def test_mh_r2_01_03_concurrent_same_key_and_conflict(tmp_path: Path) -> None:
    """MH-R2-01/03: 两个独立 Gateway 并发同一 idempotency_key 最多派发一次；同 Key 异请求明确冲突。"""
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'conc_idem.sqlite'}")
    Base.metadata.create_all(mgr.engine)
    cfg = _budget_cfg()
    dispatch_count = 0
    count_lock = threading.Lock()

    def _counted(*a):
        nonlocal dispatch_count
        with count_lock:
            dispatch_count += 1
        return ProviderResponse('{"hypotheses":[]}', 10, 5, Decimal("1.00"), 5)

    barrier = threading.Barrier(2)
    results: list[str] = []
    res_lock = threading.Lock()

    def _worker(idx: int) -> None:
        local_mgr = DatabaseManager(f"sqlite:///{tmp_path / 'conc_idem.sqlite'}")
        gw = AIGateway(provider=OfflineMockProvider(handler=_counted), budget_cfg=cfg)
        try:
            barrier.wait(timeout=10)
            gw.call_with_isolated_tx(
                local_mgr.session,
                task_type="simple_task", trace_id="tr_same_idem",
                system_prompt="s", user_prompt="u", estimated_cost_usd=Decimal("1.00"),
                billing_month="2099-11", idempotency_key="idem_conc_1",
            )
            with res_lock:
                results.append("OK")
        except DuplicateIdempotentCallError:
            with res_lock:
                results.append("DUP")
        finally:
            local_mgr.engine.dispose()

    t1 = threading.Thread(target=_worker, args=(1,))
    t2 = threading.Thread(target=_worker, args=(2,))
    t1.start()
    t2.start()
    t1.join(timeout=10)
    t2.join(timeout=10)
    assert not t1.is_alive() and not t2.is_alive()
    assert dispatch_count == 1
    assert sorted(results) == ["DUP", "OK"]

    # MH-R2-03: 相同 idempotency_key 不同 user_prompt 必须抛冲突
    gw_conf = AIGateway(provider=OfflineMockProvider(), budget_cfg=cfg)
    with pytest.raises(AIBudgetConflictError):
        gw_conf.call_with_isolated_tx(
            mgr.session,
            task_type="simple_task", trace_id="tr_same_idem",
            system_prompt="s", user_prompt="DIFFERENT_PROMPT", estimated_cost_usd=Decimal("1.00"),
            billing_month="2099-11", idempotency_key="idem_conc_1",
        )
    mgr.engine.dispose()


def test_mh_r2_07_unknown_timeframe_does_not_bypass_continuity_guard(tmp_path: Path) -> None:
    """MH-R2-07: 未配置检测周期（如 3h）不得绕过连续性守卫产生 PRICE_JUMP。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    for h, c in [(0, "90000"), (1, "95000")]:
        _ingest(ing, market_type="perp", symbol="BTCUSDT", et=t0 + timedelta(hours=h), close=c)
    cutoff = t0 + timedelta(hours=3)
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    svc = DatasetService(version_store=vs, market_store=st)
    svc.freeze_dataset(
        dataset_version_id="dsv_unk_tf", dataset_name="u", dataset_purpose="r2",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=2),
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r2", actor_role=ActorRole.HUNTER_AGENT)
    # 使用 mock 包装返回 timeframe="3h" 的数据检验 scanner 守卫（不篡改市场契约）
    class _UnknownTFView:
        _actor_role = ActorRole.HUNTER_AGENT
        def get_dataset_summary(self, dvid): return view.get_dataset_summary(dvid)
        def query_bound_universe_as_of(self, **kw): return []
        def query_dataset_as_of(self, **kw):
            if kw.get("data_type") != "ohlcv":
                return []
            return view.query_dataset_as_of(dataset_version_id="dsv_unk_tf", decision_time=cutoff, data_type="ohlcv", timeframe="1h")
    res = DeterministicAnomalyScanner().scan(_UnknownTFView(), dataset_version_id="dsv_unk_tf", decision_time=cutoff, timeframe="3h")
    assert all(s.anomaly_type != "PRICE_JUMP" for s in res.signals)
    assert any("price_jump_unsupported_timeframe(3h)" in x for x in res.skipped_reasons)


def test_mh_r2_09_11_error_sanitization_and_index_column_tamper(tmp_path: Path) -> None:
    """MH-R2-09/11: 报告脱敏不泄露敏感原文；篡改 decision_time/created_at 索引列重开检出。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    for h, c in enumerate(["90000", "90000", "95000"]):
        _ingest(ing, market_type="perp", symbol="BTCUSDT", et=t0 + timedelta(hours=h), close=c)
    cutoff = t0 + timedelta(hours=4)
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    svc = DatasetService(version_store=vs, market_store=st)
    svc.freeze_dataset(
        dataset_version_id="dsv_san", dataset_name="s", dataset_purpose="r2",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=3),
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r2", actor_role=ActorRole.HUNTER_AGENT)
    store = HunterRunStore(tmp_path / "h.sqlite")
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'db.sqlite'}")
    Base.metadata.create_all(mgr.engine)

    def _leak(*a):
        raise RuntimeError("failed key=sk-secret999999 url=postgresql://u:p@db/prod path=/Users/alice/secret.pem")

    hunter = MarketHunterService(
        readonly_view=view,
        gateway=AIGateway(provider=OfflineMockProvider(handler=_leak), budget_cfg=_budget_cfg()),
        run_store=store,
    )
    with mgr.session() as db:
        rep = hunter.run_once(db, dataset_version_id="dsv_san", decision_time=cutoff, billing_month="2099-11")
    assert rep.status == "FAILED" and rep.error_code == "PROVIDER_ERROR"
    with mgr.session() as chk_db:
        st_unk = AIBudgetService.get_status(chk_db, _budget_cfg(), "2099-11")
        assert st_unk.reserved_usd == Decimal("0.05000000")
    joined = " ".join(rep.rejection_reasons)
    assert "sk-secret999999" not in joined
    assert "postgresql://" not in joined
    assert "/Users/alice" not in joined
    assert "[REDACTED]" in joined

    # MH-R2-11: 篡改索引列 decision_time 必须被检出
    con = sqlite3.connect(str(store.db_path))
    con.execute("UPDATE hunter_runs SET decision_time = '2026-01-01T00:00:00+00:00' WHERE run_id = ?", [rep.run_id])
    con.commit()
    con.close()
    with pytest.raises(ValueError, match="索引列与报告正文不一致"):
        HunterRunStore(store.db_path).get_run(rep.run_id)
    mgr.engine.dispose()


def test_mh_r1_02_04_14_22_spot_perp_volume_universe_unknown_signal_and_formal_tx(tmp_path: Path) -> None:
    """MH-R1-02/04/14/22: Spot/Perp 独立成交量倍率、同周期仅 Spot 合格拒绝 Perp、unknown_signal_id、正式 Hunter 独立事务防回滚。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    for h, (sv, pv, pc) in enumerate([("10", "100", "90000"), ("10", "100", "90000"), ("40", "100", "96000")]):
        _ingest(ing, market_type="spot", symbol="BTCUSDT", et=t0 + timedelta(hours=h), close="50000", volume=sv)
        _ingest(ing, market_type="perp", symbol="BTCUSDT", et=t0 + timedelta(hours=h), close=pc, volume=pv)

    uni = AssetUniverseRegistry(tmp_path / "uni.sqlite")
    uni.register_version(
        asset_universe_version_id="uni_s_only", universe_name="s", rule_version="r1",
        entries=[AssetUniverseEntry("binance", "spot", "BTCUSDT", "BN:S:BTCUSDT", t0 - timedelta(days=1), None, t0 - timedelta(days=1), "LISTED", "ELIGIBLE", "core", "fix", "r1")],
        created_at=t0, created_by="sys",
    )
    cutoff = t0 + timedelta(hours=4)
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    svc = DatasetService(version_store=vs, market_store=st, universe_registry=uni)
    svc.freeze_dataset(
        dataset_version_id="dsv_sp", dataset_name="sp", dataset_purpose="r2",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=3),
        series_specs=[
            DatasetSeriesSpec("binance", "spot", "BTCUSDT", "ohlcv", "1h"),
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h"),
        ],
        asset_universe_version_id="uni_s_only",
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r2", actor_role=ActorRole.HUNTER_AGENT)
    scan = DeterministicAnomalyScanner().scan(view, dataset_version_id="dsv_sp", decision_time=cutoff, timeframe="1h")
    # MH-R1-04: Perp 虽有明显 90000->96000 跳跃，但因资产池仅 Spot 合格而被拒绝
    assert any("binance:perp:BTCUSDT:universe_ineligible" in x for x in scan.skipped_reasons)
    # MH-R1-02: Spot 成交量倍率 = 40 / avg(10,10) = 4.0（未被 Perp 100 污染）
    vol_sigs = [s for s in scan.signals if s.anomaly_type == "VOLUME_SURGE"]
    assert len(vol_sigs) == 1 and vol_sigs[0].market_type == "spot" and vol_sigs[0].metric_value == Decimal("4")

    # MH-R1-14 + MH-R1-22: 正式 Hunter 使用 session_factory 独立事务，调用方回滚不丢费用，unknown_signal_id 精确命中
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'db.sqlite'}")
    Base.metadata.create_all(mgr.engine)
    store = HunterRunStore(tmp_path / "h.sqlite")
    bcfg = _budget_cfg()
    hunter = MarketHunterService(
        readonly_view=view,
        gateway=AIGateway(
            provider=OfflineMockProvider(handler=lambda *a: ProviderResponse(
                json.dumps({"hypotheses": [{"symbol": "BTCUSDT", "title": "t", "rationale": "r", "evidence_signal_ids": ["sig_missing_999"], "confidence_label": "LOW"}]}),
                20, 10, Decimal("3.50"), 4,
            )),
            budget_cfg=bcfg,
        ),
        run_store=store,
    )
    with pytest.raises(RuntimeError, match="biz_rollback"):
        with mgr.session() as caller_db:
            rep = hunter.run_once(
                None,
                dataset_version_id="dsv_sp", decision_time=cutoff, billing_month="2099-12",
                session_factory=mgr.session, idempotency_key="idem_hunter_tx_1",
            )
            raise RuntimeError("biz_rollback")
    assert rep.status == "REJECTED"
    assert any("unknown_signal_id:sig_missing_999" in x for x in rep.rejection_reasons)
    assert rep.ai_usage_id is not None
    with mgr.session() as check_db:
        st_after = AIBudgetService.get_status(check_db, bcfg, "2099-12")
        assert st_after.spent_usd == Decimal("3.50000000")
    mgr.engine.dispose()
