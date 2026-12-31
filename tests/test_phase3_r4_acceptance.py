"""PHASE 3 R4 专项验收测试：受控对账边界、覆盖传播、未来行情/Funding不变性与14字段新解释器复现。"""

from __future__ import annotations

import json
import subprocess
import sys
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


def _ingest_ohlcv(ing: MarketIngestionService, *, et: datetime, close: str, volume: str = "10", rx: datetime | None = None) -> None:
    cf = Decimal(close)
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "ohlcv", "timeframe": "1h", "event_time": et, "open_time": et,
            "close_time": et + timedelta(hours=1), "available_time": et + timedelta(hours=1),
            "received_time": rx or (et + timedelta(hours=1, seconds=5)), "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1", "is_final": True, "open": cf, "high": cf + Decimal("50"),
            "low": cf - Decimal("50"), "close": cf, "volume": Decimal(volume),
        }],
    )


def test_r4_c_reconcile_strict_guards(tmp_path: Path) -> None:
    """Work Package C: RESERVED 拒绝误对账、确认已收费禁缺金额、明确金额诚实结算、重复对账拒绝。"""
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'rec4.sqlite'}")
    Base.metadata.create_all(mgr.engine)
    cfg = _budget_cfg()
    with mgr.session() as db:
        r_res, _ = AIBudgetService.reserve_budget(
            db, budget_cfg=cfg, task_type="t", model_tier="low_cost_fast",
            estimated_cost_usd=Decimal("10.00"), trace_id="tr_res", billing_month="2099-05",
        )
        # RESERVED 不得被当作 BILLING_UNKNOWN 对账
        with pytest.raises(AIBudgetStateError, match="BILLING_UNKNOWN"):
            AIBudgetService.reconcile_unknown_reservation(
                db, budget_cfg=cfg, reservation_id=r_res.reservation_id,
                actor_role=ActorRole.SYSTEM_CORE, confirmed_billed=False,
            )
        AIBudgetService.mark_billing_unknown(db, budget_cfg=cfg, reservation_id=r_res.reservation_id)
        # confirmed_billed=True 缺失 actual_cost_usd 必须拒绝
        with pytest.raises(AIBudgetStateError, match="actual_cost_usd"):
            AIBudgetService.reconcile_unknown_reservation(
                db, budget_cfg=cfg, reservation_id=r_res.reservation_id,
                actor_role=ActorRole.HUMAN_ADMIN, confirmed_billed=True,
            )
        # 明确真实金额 4.50 诚实结算
        st_settled = AIBudgetService.reconcile_unknown_reservation(
            db, budget_cfg=cfg, reservation_id=r_res.reservation_id,
            actor_role=ActorRole.HUMAN_ADMIN, confirmed_billed=True,
            actual_cost_usd=Decimal("4.50"), input_tokens=50, output_tokens=25, latency_ms=12,
        )
        assert st_settled.spent_usd == Decimal("4.50000000")
        assert st_settled.reserved_usd == Decimal("0.00000000")
        # 重复对账拒绝
        with pytest.raises(AIBudgetStateError):
            AIBudgetService.reconcile_unknown_reservation(
                db, budget_cfg=cfg, reservation_id=r_res.reservation_id,
                actor_role=ActorRole.HUMAN_ADMIN, confirmed_billed=True,
                actual_cost_usd=Decimal("4.50"),
            )
    mgr.engine.dispose()


def test_r4_d_rejected_partial_and_budget_failed_preserve_coverage(tmp_path: Path) -> None:
    """Work Package D2: REJECTED+PARTIAL 与 BUDGET_EXHAUSTED 均必须保留真实覆盖统计与扫描证据。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    _ingest_ohlcv(ing, et=t0, close="90000")
    _ingest_ohlcv(ing, et=t0 + timedelta(hours=1), close="95000")
    cutoff = t0 + timedelta(hours=3)
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    svc = DatasetService(version_store=vs, market_store=st)
    svc.freeze_dataset(
        dataset_version_id="dsv_cov", dataset_name="c", dataset_purpose="r4",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=2),
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r4", actor_role=ActorRole.HUNTER_AGENT)
    store = HunterRunStore(tmp_path / "h.sqlite")
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'db.sqlite'}")
    Base.metadata.create_all(mgr.engine)

    # REJECTED + PARTIAL
    rep_rej = MarketHunterService(
        readonly_view=view,
        gateway=AIGateway(provider=OfflineMockProvider(handler=lambda *a: ProviderResponse('{"hypotheses":[]}', 10, 5, Decimal("0.50"), 5)), budget_cfg=_budget_cfg()),
        run_store=store,
    ).run_once(None, dataset_version_id="dsv_cov", decision_time=cutoff, billing_month="2099-06", run_id="run_rej_p", session_factory=mgr.session)
    assert rep_rej.status == "REJECTED"
    assert rep_rej.coverage_status == "PARTIAL"
    assert rep_rej.series_count == 1
    assert rep_rej.skipped_detectors_count >= 1

    # BUDGET_EXHAUSTED 保留扫描证据与覆盖
    rep_bud = MarketHunterService(
        readonly_view=view,
        gateway=AIGateway(provider=OfflineMockProvider(), budget_cfg=_budget_cfg(monthly="0.01")),
        run_store=store,
    ).run_once(None, dataset_version_id="dsv_cov", decision_time=cutoff, billing_month="2099-07", run_id="run_bud_p", estimated_cost_usd=Decimal("1.00"), session_factory=mgr.session)
    assert rep_bud.status == "FAILED" and rep_bud.error_code == "BUDGET_EXHAUSTED"
    assert rep_bud.coverage_status == "PARTIAL"
    assert len(rep_bud.signals) == 1
    mgr.engine.dispose()


def test_r4_e2_e3_future_isolation_and_full_14_field_fresh_interpreter(tmp_path: Path) -> None:
    """MH-R1-29/30: V2 含未来行情与 Funding 修订在旧决策时点检测不变；全新 Python 解释器逐项比对全部 14+ 字段。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    _ingest_ohlcv(ing, et=t0 + timedelta(hours=0), close="90000")
    _ingest_ohlcv(ing, et=t0 + timedelta(hours=1), close="90000")
    _ingest_ohlcv(ing, et=t0 + timedelta(hours=2), close="95000")
    old_cutoff = t0 + timedelta(hours=4)
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    svc = DatasetService(version_store=vs, market_store=st)
    svc.freeze_dataset(
        dataset_version_id="dsv_r4_v1", dataset_name="v1", dataset_purpose="r4",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=old_cutoff, data_cutoff=old_cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=3),
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )

    # 写入未来才可见的修订行情与未来 Funding 修订并冻结 V2
    future_rx = old_cutoff + timedelta(minutes=10)
    _ingest_ohlcv(ing, et=t0 + timedelta(hours=1), close="91000", rx=future_rx)
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "funding_rate", "timeframe": "8h", "event_time": t0, "available_time": t0,
            "received_time": future_rx, "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1", "is_final": True, "rate_kind": "SETTLED", "funding_rate": Decimal("0.0020"),
        }],
    )
    new_cutoff = old_cutoff + timedelta(minutes=20)
    svc.freeze_dataset(
        dataset_version_id="dsv_r4_v2", dataset_name="v2", dataset_purpose="r4",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=new_cutoff, data_cutoff=new_cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=3),
        series_specs=[
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h"),
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "funding_rate", "8h"),
        ],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )

    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r4", actor_role=ActorRole.HUNTER_AGENT)
    r_v1 = DeterministicAnomalyScanner().scan(view, dataset_version_id="dsv_r4_v1", decision_time=old_cutoff)
    r_v2_old = DeterministicAnomalyScanner().scan(view, dataset_version_id="dsv_r4_v2", decision_time=old_cutoff)
    assert r_v1.manifest_digest != r_v2_old.manifest_digest
    assert len(r_v1.signals) == len(r_v2_old.signals) == 1
    assert r_v1.signals[0].input_evidence_digest == r_v2_old.signals[0].input_evidence_digest
    assert r_v1.signals[0].metric_value == r_v2_old.signals[0].metric_value

    def _pack(s):
        return {
            "exchange": s.exchange,
            "market_type": s.market_type,
            "symbol": s.symbol,
            "origin_type": s.origin_type,
            "anomaly_type": s.anomaly_type,
            "metric_value": str(s.metric_value),
            "baseline_value": str(s.baseline_value),
            "threshold": str(s.threshold),
            "baseline_sample_count": s.baseline_sample_count,
            "decision_time": s.decision_time.isoformat(),
            "effective_cutoff": s.effective_cutoff.isoformat(),
            "source_revision_ids": list(s.source_revision_ids),
            "source_content_hashes": list(s.source_content_hashes),
            "input_evidence_digest": s.input_evidence_digest,
            "threshold_config_digest": s.threshold_config_digest,
            "detector_version": s.detector_version,
        }

    baseline = _pack(r_v1.signals[0])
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
s = DeterministicAnomalyScanner().scan(view, dataset_version_id='dsv_r4_v1', decision_time=datetime.fromisoformat({old_cutoff.isoformat()!r})).signals[0]
print(json.dumps({{
    'exchange': s.exchange,
    'market_type': s.market_type,
    'symbol': s.symbol,
    'origin_type': s.origin_type,
    'anomaly_type': s.anomaly_type,
    'metric_value': str(s.metric_value),
    'baseline_value': str(s.baseline_value),
    'threshold': str(s.threshold),
    'baseline_sample_count': s.baseline_sample_count,
    'decision_time': s.decision_time.isoformat(),
    'effective_cutoff': s.effective_cutoff.isoformat(),
    'source_revision_ids': list(s.source_revision_ids),
    'source_content_hashes': list(s.source_content_hashes),
    'input_evidence_digest': s.input_evidence_digest,
    'threshold_config_digest': s.threshold_config_digest,
    'detector_version': s.detector_version,
}}))
"""
    p = subprocess.run([sys.executable, "-c", sub], capture_output=True, text=True, check=True)
    assert json.loads(p.stdout.strip()) == baseline
