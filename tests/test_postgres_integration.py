"""P0-04 / R2-P0-02 / R2-P0-03 / R2-P1-04 / R3-03 PostgreSQL 16 独立临时库集成测试（严禁回退 SQLite）。"""

from __future__ import annotations

import os
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from decimal import Decimal
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, text

from core.bootstrap import BootstrapPhase, bootstrap_system
from core.config_service import ConfigService
from core.database import DatabaseManager
from core.logging_audit import AuditService
from core.models import ApprovalRequest, ConfigSnapshot, PaperAccount
from core.readiness import OperationalReadinessService
from core.security import ActorRole
from core.settings import AppSettings
from core.types import TraceContext
from portfolio.accounts import AccountService
from risk.kill_switch.service import KillSwitchService
from tests.pg_test_guard import (
    UnsafeTestDatabaseError,
    assert_safe_pg_test_target,
    build_ephemeral_pg_url,
)

PG_URL = os.environ.get("PG_TEST_DATABASE_URL", "").strip()
PG_ISOLATED = os.environ.get("PG_TEST_ISOLATED_INSTANCE", "").strip()
IS_CI = os.environ.get("CI", "").strip().lower() in {"1", "true"}

if IS_CI:
    if not PG_URL:
        pytest.fail("CI=true 但缺少 PG_TEST_DATABASE_URL，禁止跳过 PostgreSQL 集成测试")
    try:
        assert_safe_pg_test_target(PG_URL, isolated_instance=PG_ISOLATED)
    except UnsafeTestDatabaseError as exc:
        pytest.fail(f"CI=true 下 PostgreSQL 测试安全隔离条件不满足: {exc}")

if not PG_URL:
    pytestmark = pytest.mark.skip(
        reason="NOT RUN: 本地未提供 PG_TEST_DATABASE_URL，PostgreSQL 16 集成测试不得回退 SQLite"
    )


@contextmanager
def _ephemeral_pg_database(base_url: str):
    """在隔离测试实例上创建全新临时空数据库（不执行 DROP SCHEMA public CASCADE），结束自动清理。"""
    assert_safe_pg_test_target(base_url, isolated_instance=PG_ISOLATED)
    eph_name = f"aitradersys_tmp_test_{uuid.uuid4().hex[:12]}"
    eph_url = build_ephemeral_pg_url(base_url, eph_name)
    assert_safe_pg_test_target(eph_url, isolated_instance=PG_ISOLATED, require_ephemeral=True)

    admin_engine = create_engine(base_url, isolation_level="AUTOCOMMIT", future=True)
    with admin_engine.connect() as conn:
        conn.execute(text(f'CREATE DATABASE "{eph_name}"'))
    try:
        yield eph_url
    finally:
        with admin_engine.connect() as conn:
            conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :db AND pid <> pg_backend_pid()"
                ),
                {"db": eph_name},
            )
            conn.execute(text(f'DROP DATABASE IF EXISTS "{eph_name}"'))
        admin_engine.dispose()


def test_pg_full_lifecycle_migrations_concurrency_and_recovery(tmp_path: Path):
    with _ephemeral_pg_database(PG_URL) as eph_pg_url:
        # 1. 全新临时空库迁移 -> 降级 -> 升级
        alembic_cfg = Config("alembic.ini")
        alembic_cfg.set_main_option("sqlalchemy.url", eph_pg_url)
        command.upgrade(alembic_cfg, "head")
        command.downgrade(alembic_cfg, "base")
        command.upgrade(alembic_cfg, "head")

        settings = AppSettings(
            app_env="production",
            trading_mode="paper",
            database_url=eph_pg_url,
            duckdb_path=tmp_path / "pg_test.duckdb",
            parquet_root=tmp_path / "parquet",
            log_dir=tmp_path / "logs",
            config_dir=Path("./config"),
            admin_api_token="pg_integration_strong_token_2026",
        )

        # 2. 首次初始化
        res1, db_mgr1, duck1 = bootstrap_system(settings)
        assert res1.status == "READY"
        assert res1.bootstrap_phase == BootstrapPhase.FIRST_INITIALIZATION
        assert res1.accounts_count == 3

        # 3. 写入状态并触发 A_SPOT 熔断
        with db_mgr1.session() as db:
            a = db.get(PaperAccount, "A_SPOT")
            b = db.get(PaperAccount, "B_PERP")
            assert a and b
            assert a.created_at.tzinfo is not None
            a.current_equity = Decimal("9875.25000000")
            a.peak_equity = Decimal("10320.50000000")
            b.current_equity = Decimal("10125.75000000")
            b.peak_equity = Decimal("10250.00000000")
            KillSwitchService.trigger(
                db,
                scope="A_SPOT",
                trigger_level="DAILY_BREAKER_2PCT",
                reason="PG 集成测试熔断",
                actor_id="risk_engine",
                trace=TraceContext(account_id="A_SPOT"),
            )

        # 4. PostgreSQL 真实多连接并发审批测试 (R2-P0-03)
        assert res1.active_config is not None

        def concurrent_approve(idx: int) -> int:
            local_mgr = DatabaseManager(eph_pg_url)
            try:
                with local_mgr.session() as db:
                    b_copy = res1.active_config.model_copy(deep=True)
                    b_copy.risk.risk_limits.default_risk_per_trade_ratio = Decimal(f"0.003{idx}00")
                    snap = ConfigService.apply_approved_bundle(
                        db,
                        bundle=b_copy,
                        actor_role=ActorRole.HUMAN_ADMIN,
                        actor_id=f"pg_admin_{idx}",
                        is_human_approved=True,
                        change_reason=f"PG 并发审批测试 #{idx}",
                        trace=TraceContext(),
                    )
                    return snap.version_num
            finally:
                local_mgr.engine.dispose()

        with ThreadPoolExecutor(max_workers=2) as pool:
            versions = sorted(list(pool.map(concurrent_approve, [1, 2])))
        assert versions == [2, 3]

        with db_mgr1.session() as db:
            active_cnt = db.query(ConfigSnapshot).filter(
                ConfigSnapshot.scope == "GLOBAL", ConfigSnapshot.status == "ACTIVE"
            ).count()
            assert active_cnt == 1
            assert ConfigService.get_active_snapshot(db).version_num == 3
            assert db.query(ApprovalRequest).count() == 2

        # 5. PostgreSQL 真实多连接并发审计测试 + 幂等去重 + 事务回滚 (R2-P1-04)
        def concurrent_audit(idx: int) -> None:
            local_mgr = DatabaseManager(eph_pg_url)
            try:
                with local_mgr.session() as db:
                    AuditService.append(
                        db,
                        event_type="PG_CONCURRENT_AUDIT",
                        actor_role=ActorRole.SYSTEM_CORE.value,
                        actor_id=f"pg_worker_{idx}",
                        action="AUDIT_ACT",
                        resource_type="pg_test",
                        resource_id=f"r_{idx}",
                        trace=TraceContext(),
                        detail={"idx": idx},
                    )
            finally:
                local_mgr.engine.dispose()

        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(concurrent_audit, range(10)))

        with db_mgr1.session() as db:
            fixed_t = TraceContext(event_id="evt_pg_idempotent_1")
            r_a = AuditService.append(
                db, event_type="PG_IDEM", actor_role="SYSTEM_CORE", actor_id="a",
                action="ACT", resource_type="t", resource_id="1", trace=fixed_t,
            )
            r_b = AuditService.append(
                db, event_type="PG_IDEM", actor_role="SYSTEM_CORE", actor_id="a",
                action="ACT", resource_type="t", resource_id="1", trace=fixed_t,
            )
            assert r_a.audit_id == r_b.audit_id

        with pytest.raises(RuntimeError, match="pg_rollback"):
            with db_mgr1.session() as db:
                AuditService.append(
                    db, event_type="PG_RB", actor_role="SYSTEM_CORE", actor_id="test",
                    action="ACT", resource_type="t", resource_id="1", trace=TraceContext(),
                )
                raise RuntimeError("pg_rollback")

        # 6. 模拟重启检查
        db_mgr1.engine.dispose()
        res2, db_mgr2, duck2 = bootstrap_system(settings)
        assert res2.bootstrap_phase == BootstrapPhase.NORMAL_RESTART
        assert res2.config_version_num == 3

        with db_mgr2.session() as db:
            accs = {x.account_id: x for x in AccountService.list_accounts(db)}
            assert len(accs) == 3
            assert accs["A_SPOT"].current_equity == Decimal("9875.25000000")
            assert accs["A_SPOT"].peak_equity == Decimal("10320.50000000")
            assert accs["B_PERP"].current_equity == Decimal("10125.75000000")
            assert KillSwitchService.is_blocked(db, "A_SPOT") is True
            assert KillSwitchService.is_blocked(db, "B_PERP") is False
            ok, bad = AuditService.verify_chain(db)
            assert ok is True and bad is None
            db_mgr2.engine.dispose()

        # 7. 数据库不可用降级
        bad_mgr = DatabaseManager("postgresql+psycopg://bad:bad@127.0.0.1:59999/none?connect_timeout=1")
        report_down = OperationalReadinessService.evaluate(
            settings=settings, db_mgr=bad_mgr, duck_store=duck2
        )
        assert report_down.infrastructure_ready is False
        assert report_down.allow_new_risk is False
        assert report_down.risk_reduction_available is False
        assert "database_unavailable" in report_down.degraded_reasons

        # 8. TD-02 / R2-P1-01: 空月份 AI 预算多连接真实并发预占保护（$50 月额度下两个并发 $30 申请只能批准一个）
        import threading
        from agents.budget import AIBudgetExhaustedError, AIBudgetService
        from core.config_schema import AIBudgetConfig

        empty_month = "2099-01"
        budget_cfg = AIBudgetConfig(
            monthly_budget_usd=Decimal("50.00"),
            warning_threshold_ratio=Decimal("0.80"),
            hard_stop_threshold_ratio=Decimal("1.00"),
            max_calls_per_task=20,
            allow_ai_budget_auto_increase=False,
            model_routing={
                "simple_task": "low_cost_fast",
                "complex_research": "high_reasoning",
                "independent_verification": "strict_reasoning",
            },
        )
        barrier = threading.Barrier(2)
        outcomes: list[str] = []
        outcomes_lock = threading.Lock()

        def _try_reserve(idx: int) -> None:
            local_mgr = DatabaseManager(eph_pg_url)
            try:
                barrier.wait(timeout=10)
                with local_mgr.session() as local_db:
                    AIBudgetService.reserve_budget(
                        local_db,
                        budget_cfg=budget_cfg,
                        task_type="pg_concurrency_test",
                        model_tier="low_cost_fast",
                        estimated_cost_usd=Decimal("30.00"),
                        trace_id=f"tr_pg_bud_{idx}",
                        billing_month=empty_month,
                    )
                with outcomes_lock:
                    outcomes.append("OK")
            except AIBudgetExhaustedError:
                with outcomes_lock:
                    outcomes.append("EXHAUSTED")
            finally:
                local_mgr.engine.dispose()

        t1 = threading.Thread(target=_try_reserve, args=(1,))
        t2 = threading.Thread(target=_try_reserve, args=(2,))
        t1.start()
        t2.start()
        t1.join(timeout=15)
        t2.join(timeout=15)
        assert not t1.is_alive() and not t2.is_alive()
        assert sorted(outcomes) == ["EXHAUSTED", "OK"]
        verify_mgr = DatabaseManager(eph_pg_url)
        try:
            with verify_mgr.session() as db:
                st_after = AIBudgetService.get_status(db, budget_cfg, empty_month)
                assert st_after.reserved_usd == Decimal("30.00000000")
                assert st_after.remaining_usd == Decimal("20.00000000")
        finally:
            verify_mgr.engine.dispose()

        # 9. MH-R1-21: PG16 真实独立连接预占(30) 与 结算(已有30 -> 实际30) 并发交叉，不得丢失预算占用
        mix_month = "2099-07"
        seed_mgr = DatabaseManager(eph_pg_url)
        try:
            with seed_mgr.session() as seed_db:
                r_existing, _ = AIBudgetService.reserve_budget(
                    seed_db,
                    budget_cfg=budget_cfg,
                    task_type="pg_mix_seed",
                    model_tier="low_cost_fast",
                    estimated_cost_usd=Decimal("30.00"),
                    trace_id="tr_pg_mix_seed",
                    billing_month=mix_month,
                )
                existing_res_id = r_existing.reservation_id
        finally:
            seed_mgr.engine.dispose()
        mix_barrier = threading.Barrier(2)
        mix_outcomes: dict[str, str] = {}
        mix_lock = threading.Lock()

        def _mix_reserve() -> None:
            m = DatabaseManager(eph_pg_url)
            try:
                mix_barrier.wait(timeout=10)
                with m.session() as db:
                    AIBudgetService.reserve_budget(
                        db,
                        budget_cfg=budget_cfg,
                        task_type="pg_mix_reserve",
                        model_tier="low_cost_fast",
                        estimated_cost_usd=Decimal("30.00"),
                        trace_id="tr_pg_mix_res",
                        billing_month=mix_month,
                    )
                with mix_lock:
                    mix_outcomes["reserve"] = "OK"
            except AIBudgetExhaustedError:
                with mix_lock:
                    mix_outcomes["reserve"] = "EXHAUSTED"
            finally:
                m.engine.dispose()

        def _mix_settle() -> None:
            m = DatabaseManager(eph_pg_url)
            try:
                mix_barrier.wait(timeout=10)
                with m.session() as db:
                    AIBudgetService.settle_reservation(
                        db,
                        budget_cfg=budget_cfg,
                        reservation_id=existing_res_id,
                        actual_cost_usd=Decimal("30.00"),
                        input_tokens=100,
                        output_tokens=50,
                        latency_ms=10,
                        outcome="SUCCESS",
                    )
                with mix_lock:
                    mix_outcomes["settle"] = "OK"
            finally:
                m.engine.dispose()

        mt1 = threading.Thread(target=_mix_reserve)
        mt2 = threading.Thread(target=_mix_settle)
        mt1.start()
        mt2.start()
        mt1.join(timeout=15)
        mt2.join(timeout=15)
        assert not mt1.is_alive() and not mt2.is_alive()
        assert mix_outcomes == {"reserve": "EXHAUSTED", "settle": "OK"}
        check_mgr = DatabaseManager(eph_pg_url)
        try:
            with check_mgr.session() as db:
                st_mix = AIBudgetService.get_status(db, budget_cfg, mix_month)
                assert st_mix.spent_usd == Decimal("30.00000000")
                assert st_mix.reserved_usd == Decimal("0.00000000")
                assert st_mix.remaining_usd == Decimal("20.00000000")
        finally:
            check_mgr.engine.dispose()

        # 10. MH-R1-24: Provider 调用期间不得长期持有月份行锁（独立 PG 连接在 Provider 暂停期间完成同月预占 COMMIT）
        nb_month = "2099-08"
        in_provider = threading.Event()
        release_provider = threading.Event()
        nb_errors: list[Exception] = []

        from agents.gateway import AIGateway, OfflineMockProvider, ProviderResponse

        def _slow_provider(*a):
            in_provider.set()
            assert release_provider.wait(timeout=15), "provider release timed out"
            return ProviderResponse('{"hypotheses":[]}', 50, 20, Decimal("5.00"), 10)

        gw_nb = AIGateway(provider=OfflineMockProvider(handler=_slow_provider), budget_cfg=budget_cfg)

        def _caller_a() -> None:
            m = DatabaseManager(eph_pg_url)
            try:
                gw_nb.call_with_isolated_tx(
                    m.session,
                    task_type="simple_task", trace_id="tr_pg_nb_a",
                    system_prompt="s", user_prompt="u", estimated_cost_usd=Decimal("5.00"),
                    billing_month=nb_month, idempotency_key="idem_pg_nb_a",
                )
            except Exception as exc:
                nb_errors.append(exc)
            finally:
                m.engine.dispose()

        th_a = threading.Thread(target=_caller_a)
        th_a.start()
        assert in_provider.wait(timeout=10), "caller A did not reach provider"
        # 在 Provider 尚未返回时，独立连接必须成功完成同月 $10 预占并 COMMIT（证明无长持月份行锁）
        other_mgr = DatabaseManager(eph_pg_url)
        try:
            with other_mgr.session() as other_db:
                r_b, _ = AIBudgetService.reserve_budget(
                    other_db,
                    budget_cfg=budget_cfg,
                    task_type="pg_nb_b",
                    model_tier="low_cost_fast",
                    estimated_cost_usd=Decimal("10.00"),
                    trace_id="tr_pg_nb_b",
                    billing_month=nb_month,
                )
                assert r_b.status == "RESERVED"
        finally:
            other_mgr.engine.dispose()
        release_provider.set()
        th_a.join(timeout=15)
        assert not th_a.is_alive()
        assert not nb_errors
        final_nb_mgr = DatabaseManager(eph_pg_url)
        try:
            with final_nb_mgr.session() as db:
                st_nb = AIBudgetService.get_status(db, budget_cfg, nb_month)
                assert st_nb.spent_usd == Decimal("5.00000000")
                assert st_nb.reserved_usd == Decimal("10.00000000")
                assert st_nb.remaining_usd == Decimal("35.00000000")
        finally:
            final_nb_mgr.engine.dispose()

        # 11. MH-R1-22: 正式 from_runtime() Hunter 预算事务独立于调用方未提交业务事务（回滚业务事务不影响 Reservation/Usage）
        import json as _json
        import sqlite3 as _sqlite3
        from datetime import datetime as _dt, timedelta as _td, timezone as _tz
        from sqlalchemy import select as _select

        from agents.hunter import HunterRunStore, MarketHunterService
        from core.models import AIBudgetReservation, AIBudgetUsage, AuditLog
        from core.security import DataZone
        from data.collectors.base import initialize_trusted_data_store
        from data.collectors.ingestion import MarketIngestionService
        from data.datasets import DataQualification, DatasetSeriesSpec, DatasetService, DatasetVersionStore
        from data.service import PlatformDataService
        from data.storage.duckdb_store import PITQueryMode

        iso_settings = AppSettings(
            app_env="development", trading_mode="paper", database_url=eph_pg_url,
            duckdb_path=tmp_path / "pg_iso.duckdb", parquet_root=tmp_path / "pg_iso_pq",
            log_dir=tmp_path / "pg_iso_logs", config_dir=Path("./config"),
            admin_api_token="dev_strong_token_123456",
        )
        iso_boot, iso_mgr, iso_duck = bootstrap_system(iso_settings)
        assert iso_boot.active_config is not None
        initialize_trusted_data_store(iso_duck, config=iso_boot.active_config, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
        t0_iso = _dt(2026, 12, 1, 0, 0, tzinfo=_tz.utc)
        ing_iso = MarketIngestionService(iso_duck)
        for h_i, (c_i, v_i) in enumerate([("90000", "10"), ("90000", "10"), ("96000", "50")]):
            cf_i = Decimal(c_i)
            ing_iso.ingest_records(
                exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
                records=[{
                    "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
                    "data_type": "ohlcv", "timeframe": "1h", "event_time": t0_iso + _td(hours=h_i),
                    "open_time": t0_iso + _td(hours=h_i), "close_time": t0_iso + _td(hours=h_i + 1),
                    "available_time": t0_iso + _td(hours=h_i + 1), "received_time": t0_iso + _td(hours=h_i + 1, seconds=5),
                    "availability_basis": "OBSERVED_LIVE", "data_version": "v1", "is_final": True,
                    "open": cf_i, "high": cf_i + Decimal("50"), "low": cf_i - Decimal("50"),
                    "close": cf_i, "volume": Decimal(v_i),
                }],
            )
        cutoff_iso = t0_iso + _td(hours=4)
        vs_iso = DatasetVersionStore(tmp_path / "pg_iso_dsv.sqlite")
        dsvc_iso = DatasetService(version_store=vs_iso, market_store=iso_duck)
        dsvc_iso.freeze_dataset(
            dataset_version_id="dsv_pg_iso", dataset_name="pg_iso", dataset_purpose="mh_r1_22",
            data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
            query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff_iso, data_cutoff=cutoff_iso,
            window_start=t0_iso, window_end=t0_iso + _td(hours=3),
            series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
            actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
        )
        pds_iso = PlatformDataService.initialize_from_runtime(iso_settings, actor_role=ActorRole.SYSTEM_CORE, dataset_service=dsvc_iso)
        iso_run_store = HunterRunStore(tmp_path / "pg_iso_hunter.sqlite")

        def _iso_handler(model_tier: str, sys_p: str, usr_p: str, max_tokens: int) -> ProviderResponse:
            sig_id = _json.loads(usr_p)["signals"][0]["signal_id"]
            return ProviderResponse(
                content=_json.dumps({
                    "hypotheses": [{
                        "symbol": "BTCUSDT", "title": "PG isolated", "rationale": "Sharp move",
                        "evidence_signal_ids": [sig_id], "confidence_label": "LOW",
                    }]
                }),
                input_tokens=80, output_tokens=30, actual_cost_usd=Decimal("0.03"), latency_ms=12,
                provider_name="offline_mock",
            )

        iso_hunter = MarketHunterService.from_runtime(
            platform_data_service=pds_iso, db_mgr=iso_mgr,
            provider=OfflineMockProvider(handler=_iso_handler),
            actor_identity="hunter:pg_iso", run_store=iso_run_store,
        )
        biz_mgr = DatabaseManager(eph_pg_url)
        biz_trace = TraceContext(trace_id="tr_pg_iso_rollback")
        try:
            with biz_mgr.SessionLocal() as biz_db:
                AuditService.append(
                    biz_db,
                    event_type="PG_ISO_TEST",
                    actor_role=ActorRole.SYSTEM_CORE.value,
                    actor_id="test:pg_iso",
                    action="UNCOMMITTED_PROBE",
                    resource_type="test",
                    resource_id="res_pg_iso_rollback",
                    trace=biz_trace,
                )
                biz_db.flush()
                # 在调用方业务事务未提交期间，独立连接运行正式 MarketHunterService.from_runtime()
                rep_iso = iso_hunter.run_once(
                    dataset_version_id="dsv_pg_iso",
                    decision_time=cutoff_iso,
                    run_id="run_pg_iso_22",
                    trace_id="tr_pg_hunter_22",
                )
                assert rep_iso.status == "COMPLETED"
                biz_db.rollback()
        finally:
            biz_mgr.engine.dispose()

        verify_iso_mgr = DatabaseManager(eph_pg_url)
        try:
            with verify_iso_mgr.session() as vdb:
                rolled_back_audit = vdb.execute(
                    _select(AuditLog).where(AuditLog.resource_id == "res_pg_iso_rollback")
                ).scalar_one_or_none()
                assert rolled_back_audit is None
                usage_iso = vdb.execute(
                    _select(AIBudgetUsage).where(AIBudgetUsage.usage_id == rep_iso.ai_usage_id)
                ).scalar_one_or_none()
                assert usage_iso is not None
                res_iso = vdb.execute(
                    _select(AIBudgetReservation).where(AIBudgetReservation.reservation_id == usage_iso.reservation_id)
                ).scalar_one_or_none()
                assert res_iso is not None and res_iso.status == "SETTLED"
        finally:
            verify_iso_mgr.engine.dispose()
            iso_mgr.engine.dispose()

        con_iso = _sqlite3.connect(str(iso_run_store.db_path))
        cs_iso = con_iso.execute("SELECT claim_status FROM hunter_run_claims WHERE run_id = 'run_pg_iso_22'").fetchone()[0]
        con_iso.close()
        assert cs_iso == rep_iso.status
