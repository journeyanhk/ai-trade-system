"""PHASE 3 R3 专项验收测试：可信 from_runtime、ACTIVE 配置绑定、对账权限、研究资格、双市场成交量与独立索引篡改。"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from agents.budget import AIBudgetService
from agents.gateway import AIGateway, OfflineMockProvider, ProviderResponse
from agents.hunter import (
    DeterministicAnomalyScanner,
    HunterRunStore,
    MarketHunterService,
    ResearchDataEligibility,
)
from core.bootstrap import bootstrap_system
from core.config_schema import load_and_validate_config_dir
from core.config_service import ConfigService
from core.database import DatabaseManager
from core.models import Base
from core.security import ActorRole, DataZone, SecurityViolationError
from core.settings import AppSettings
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
from data.service import PlatformDataService
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode


def _ingest(ing: MarketIngestionService, *, market_type: str, et: datetime, close: str, volume: str = "10") -> None:
    cf = Decimal(close)
    ing.ingest_records(
        exchange="binance", market_type=market_type, symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": market_type, "symbol": "BTCUSDT",
            "data_type": "ohlcv", "timeframe": "1h", "event_time": et, "open_time": et,
            "close_time": et + timedelta(hours=1), "available_time": et + timedelta(hours=1),
            "received_time": et + timedelta(hours=1, seconds=5), "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1", "is_final": True, "open": cf, "high": cf + Decimal("50"),
            "low": cf - Decimal("50"), "close": cf, "volume": Decimal(volume),
        }],
    )


def test_r3_a1_a2_from_runtime_binds_active_config_and_forbids_db_and_month(tmp_path: Path) -> None:
    """R3-A1/A2/MH-R1-19/20/22/MH-R2-04: 正式 from_runtime 绑定 ACTIVE 配置、禁传入 db 与 billing_month、调用方回滚不丢费用。"""
    from alembic import command
    from alembic.config import Config

    db_url = f"sqlite:///{tmp_path / 'rt.sqlite'}"
    alembic_cfg = Config("alembic.ini")
    alembic_cfg.set_main_option("sqlalchemy.url", db_url)
    command.upgrade(alembic_cfg, "head")

    settings = AppSettings(
        app_env="development",
        trading_mode="paper",
        database_url=db_url,
        duckdb_path=tmp_path / "rt.duckdb",
        parquet_root=tmp_path / "pq",
        log_dir=tmp_path / "logs",
        config_dir=Path("./config"),
        admin_api_token="dev_strong_token_123456",
    )
    boot_res, db_mgr, duck = bootstrap_system(settings)
    assert boot_res.status == "READY"
    with db_mgr.session() as db:
        snap = ConfigService.get_active_snapshot(db)
        assert snap is not None
        active_ver, active_hash = snap.config_version_id, snap.config_hash

    assert boot_res.active_config is not None
    initialize_trusted_data_store(duck, config=boot_res.active_config, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(duck)
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    for h, c in enumerate(["90000", "90000", "95000"]):
        _ingest(ing, market_type="perp", et=t0 + timedelta(hours=h), close=c)
    cutoff = t0 + timedelta(hours=4)
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    dsvc = DatasetService(version_store=vs, market_store=duck)
    dsvc.freeze_dataset(
        dataset_version_id="dsv_rt", dataset_name="rt", dataset_purpose="r3",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=3),
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    pds = PlatformDataService.initialize_from_runtime(settings, actor_role=ActorRole.SYSTEM_CORE, dataset_service=dsvc)
    prov = OfflineMockProvider(handler=lambda *a: ProviderResponse('{"hypotheses":[]}', 15, 10, Decimal("2.25"), 5))
    store = HunterRunStore(tmp_path / "h.sqlite")
    hunter = MarketHunterService.from_runtime(
        platform_data_service=pds, db_mgr=db_mgr, provider=prov, actor_identity="hunter:prod", run_store=store
    )
    assert hunter.config_version_id == active_ver
    assert hunter.config_hash == active_hash

    # 禁传入 db / billing_month
    with pytest.raises(SecurityViolationError, match="MH-R2-04"):
        with db_mgr.session() as caller_db:
            hunter.run_once(caller_db, dataset_version_id="dsv_rt", decision_time=cutoff)
    with pytest.raises(SecurityViolationError, match="R3-A2"):
        hunter.run_once(dataset_version_id="dsv_rt", decision_time=cutoff, billing_month="2099-01")

    # 独立事务先成功结算费用，随后调用方业务事务真实写入 + flush + 回滚（SQLite 下避免同连接单写锁死锁）
    from core.logging_audit import AuditService
    from core.models import AuditLog
    from core.types import TraceContext

    rep = hunter.run_once(dataset_version_id="dsv_rt", decision_time=cutoff, run_id="run_rt_1")
    created_audit_id: str | None = None
    with pytest.raises(RuntimeError, match="biz_tx_rollback"):
        with db_mgr.session() as biz_db:
            a_row = AuditService.append(
                biz_db,
                event_type="TEST_RB",
                actor_role="SYSTEM_CORE",
                actor_id="t",
                action="A",
                resource_type="r",
                resource_id="1",
                trace=TraceContext(event_id="evt_rb_test_1"),
            )
            created_audit_id = a_row.audit_id
            biz_db.flush()
            raise RuntimeError("biz_tx_rollback")

    assert rep.ai_usage_id is not None and created_audit_id is not None
    with db_mgr.session() as chk:
        assert chk.get(AuditLog, created_audit_id) is None
        st_bud = AIBudgetService.get_status(chk, hunter.gateway.budget_cfg)
        assert st_bud.spent_usd == Decimal("2.25000000")
    db_mgr.engine.dispose()


def test_r3_a2_missing_active_config_fails_closed(tmp_path: Path) -> None:
    """R3-A2: 数据库缺少 ACTIVE 配置快照时，from_runtime 必须 Fail-Closed 禁止回退 YAML。"""
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'empty.sqlite'}")
    Base.metadata.create_all(mgr.engine)
    with pytest.raises(RuntimeError, match="ACTIVE_CONFIG_MISSING"):
        MarketHunterService.from_runtime(
            platform_data_service=object(), db_mgr=mgr, provider=OfflineMockProvider(),
            actor_identity="h", run_store=HunterRunStore(tmp_path / "h.sqlite"),
        )
    mgr.engine.dispose()


def test_r3_a5_reconcile_unknown_reservation_requires_admin_role(tmp_path: Path) -> None:
    """R3-A5: BILLING_UNKNOWN 对账释放仅允许 SYSTEM_CORE/HUMAN_ADMIN，拒绝普通研究角色。"""
    mgr = DatabaseManager(f"sqlite:///{tmp_path / 'rec.sqlite'}")
    Base.metadata.create_all(mgr.engine)
    from core.config_schema import AIBudgetConfig
    bcfg = AIBudgetConfig(
        monthly_budget_usd=Decimal("50.00"), warning_threshold_ratio=Decimal("0.80"),
        hard_stop_threshold_ratio=Decimal("1.00"), max_calls_per_task=5, allow_ai_budget_auto_increase=False,
        model_routing={"simple_task": "low_cost_fast", "complex_research": "high_reasoning", "independent_verification": "strict_reasoning"},
    )
    with mgr.session() as db:
        res, _ = AIBudgetService.reserve_budget(
            db, budget_cfg=bcfg, task_type="t", model_tier="low_cost_fast",
            estimated_cost_usd=Decimal("10.00"), trace_id="tr", billing_month="2099-05",
        )
        AIBudgetService.mark_billing_unknown(db, budget_cfg=bcfg, reservation_id=res.reservation_id)
        with pytest.raises(SecurityViolationError):
            AIBudgetService.reconcile_unknown_reservation(
                db, budget_cfg=bcfg, reservation_id=res.reservation_id,
                actor_role=ActorRole.HUNTER_AGENT, confirmed_billed=False,
            )
        st_after = AIBudgetService.reconcile_unknown_reservation(
            db, budget_cfg=bcfg, reservation_id=res.reservation_id,
            actor_role=ActorRole.SYSTEM_CORE, confirmed_billed=False,
        )
        assert st_after.reserved_usd == Decimal("0.00000000")
    mgr.engine.dispose()


def test_r3_b1_eligibility_rejects_disallowed_qualification() -> None:
    """R3-B1: ResearchDataEligibility 严格拒绝非 FROZEN / 非 VERIFIED_PIT / Sealed Holdout。"""
    bad = ResearchDataEligibility.evaluate({
        "status": "FROZEN", "data_qualification": "EXPLORATORY_ESTIMATED",
        "query_mode": "OBSERVED_AS_OF", "data_zone": "Historical Research",
    })
    assert bad.eligible is False and bad.reason_code == "QUALITY_REJECTED"
    ok = ResearchDataEligibility.evaluate({
        "status": "FROZEN", "data_qualification": "VERIFIED_PIT",
        "query_mode": "OBSERVED_AS_OF", "data_zone": "Historical Research",
    })
    assert ok.eligible is True


def test_r3_c2_dual_eligible_spot_perp_volumes_and_separate_index_tamper(tmp_path: Path) -> None:
    """MH-R1-02 / MH-R2-11 / MH-R2-12: 双市场同时合格各自独立计算倍率；分别篡改 decision_time 与 created_at 均检出。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    st = DuckDBParquetStore(tmp_path / "m.duckdb", tmp_path / "pq")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    for h, (sv, pv) in enumerate([("10", "100"), ("10", "100"), ("40", "500")]):
        _ingest(ing, market_type="spot", et=t0 + timedelta(hours=h), close="50000", volume=sv)
        _ingest(ing, market_type="perp", et=t0 + timedelta(hours=h), close="60000", volume=pv)
    uni = AssetUniverseRegistry(tmp_path / "uni.sqlite")
    uni.register_version(
        asset_universe_version_id="uni_both", universe_name="b", rule_version="r1",
        entries=[
            AssetUniverseEntry("binance", "spot", "BTCUSDT", "BN:S:BTCUSDT", t0 - timedelta(days=1), None, t0 - timedelta(days=1), "LISTED", "ELIGIBLE", "core", "fix", "r1"),
            AssetUniverseEntry("binance", "perp", "BTCUSDT", "BN:P:BTCUSDT", t0 - timedelta(days=1), None, t0 - timedelta(days=1), "LISTED", "ELIGIBLE", "core", "fix", "r1"),
        ],
        created_at=t0, created_by="sys",
    )
    cutoff = t0 + timedelta(hours=4)
    vs = DatasetVersionStore(tmp_path / "dsv.sqlite")
    svc = DatasetService(version_store=vs, market_store=st, universe_registry=uni)
    svc.freeze_dataset(
        dataset_version_id="dsv_both", dataset_name="both", dataset_purpose="r3",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=3),
        series_specs=[
            DatasetSeriesSpec("binance", "spot", "BTCUSDT", "ohlcv", "1h"),
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h"),
        ],
        asset_universe_version_id="uni_both",
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    view = ReadOnlyResearchDataView(dataset_service=svc, actor_identity="hunter:r3", actor_role=ActorRole.HUNTER_AGENT)
    res = DeterministicAnomalyScanner().scan(view, dataset_version_id="dsv_both", decision_time=cutoff, timeframe="1h")
    assert res.coverage_status == "PARTIAL" or res.coverage_status == "FULL"
    by_mt = {s.market_type: s.metric_value for s in res.signals if s.anomaly_type == "VOLUME_SURGE"}
    assert by_mt == {"spot": Decimal("4"), "perp": Decimal("5")}

    # MH-R2-11: 分别只修改 decision_time 和 created_at，重开均必须拒绝
    for col in ("decision_time", "created_at"):
        store = HunterRunStore(tmp_path / f"h_{col}.sqlite")
        from core.config_schema import AIBudgetConfig
        bcfg = AIBudgetConfig(
            monthly_budget_usd=Decimal("50.00"), warning_threshold_ratio=Decimal("0.80"),
            hard_stop_threshold_ratio=Decimal("1.00"), max_calls_per_task=5, allow_ai_budget_auto_increase=False,
            model_routing={"simple_task": "low_cost_fast", "complex_research": "high_reasoning", "independent_verification": "strict_reasoning"},
        )
        mgr = DatabaseManager(f"sqlite:///{tmp_path / f'db_{col}.sqlite'}")
        Base.metadata.create_all(mgr.engine)
        with mgr.session() as db:
            rep = MarketHunterService(
                readonly_view=view, gateway=AIGateway(provider=OfflineMockProvider(), budget_cfg=bcfg), run_store=store
            ).run_once(db, dataset_version_id="dsv_both", decision_time=cutoff, billing_month="2099-06")
        con = sqlite3.connect(str(store.db_path))
        con.execute(f"UPDATE hunter_runs SET {col} = '2026-01-01T00:00:00+00:00' WHERE run_id = ?", [rep.run_id])
        con.commit()
        con.close()
        with pytest.raises(ValueError, match="索引列与报告正文不一致"):
            HunterRunStore(store.db_path).get_run(rep.run_id)
        mgr.engine.dispose()
