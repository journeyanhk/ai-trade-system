"""PHASE 2.7 R1 独立审查专项验收测试（DSV-R1-02..25）。"""

from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole, DataZone, SecurityViolationError
from data.aggregation.engine import AggregationService
from data.aggregation.store import make_derived_series_key
from data.collectors.base import initialize_trusted_data_store
from data.collectors.ingestion import MarketIngestionService
from data.contracts import DataConflictError, DataContractError
from data.datasets import (
    AssetUniverseEntry,
    AssetUniverseRegistry,
    DataQualification,
    DatasetLifecycleStatus,
    DatasetOriginType,
    DatasetSeriesSpec,
    DatasetService,
    DatasetVersionStore,
    HoldoutAccessAuditor,
    HoldoutAuditWriteError,
)
from data.derivatives import FundingCashflowCalculator, FundingPositionSnapshot
from data.service import PlatformDataService
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode
from data.validation import DataQualityMonitor, DataQualityStore


def _make_env(tmp_path: Path, name: str):
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    agg = AggregationService(st)
    qs = DataQualityStore(tmp_path / f"dq_{name}.sqlite")
    vs = DatasetVersionStore(tmp_path / f"dsv_{name}.sqlite")
    uni = AssetUniverseRegistry(tmp_path / f"uni_{name}.sqlite")
    aud = HoldoutAccessAuditor(tmp_path / f"audit_{name}.sqlite")
    svc = DatasetService(
        version_store=vs,
        market_store=st,
        derived_store=agg.derived_store,
        quality_store=qs,
        universe_registry=uni,
        holdout_auditor=aud,
    )
    return st, ing, agg, qs, vs, uni, aud, svc


def _ingest_ohlcv(ing: MarketIngestionService, *, event_time: datetime, close: str, rx: datetime, market_type: str = "perp") -> None:
    ing.ingest_records(
        exchange="binance", market_type=market_type, symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": market_type, "symbol": "BTCUSDT",
            "data_type": "ohlcv", "timeframe": "1h", "event_time": event_time, "open_time": event_time,
            "close_time": event_time + timedelta(hours=1), "available_time": event_time + timedelta(hours=1),
            "received_time": rx, "availability_basis": "OBSERVED_LIVE", "data_version": "v1", "is_final": True,
            "open": Decimal("90000"), "high": Decimal("91000"), "low": Decimal("89000"),
            "close": Decimal(close), "volume": Decimal("10"),
        }],
    )


def test_dsv_r1_10_11_12_13_runtime_wiring_audit_times_and_trigger_fail_closed(tmp_path: Path) -> None:
    """DSV-R1-10/11/12/13: PlatformDataService 接线、真实访问时间 vs 模拟时间、业务回滚保留审计、真实 Trigger 故障 Fail-Closed。"""
    st, ing, _, _, vs, _, aud, svc = _make_env(tmp_path, "r1_aud_trig")
    t0 = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t1 + timedelta(seconds=5))
    svc._freeze_internal(
        dataset_version_id="dsv_ho_r1", dataset_name="ho", dataset_purpose="eval",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.SEALED_HOLDOUT,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
        research_as_of=t1 + timedelta(minutes=10), data_cutoff=t1 + timedelta(minutes=10),
        window_start=t0, window_end=t1,
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
        source_identity="offline_holdout_fixture", algorithm_version="dataset_v2.7",
        assumption_version="default_v1", asset_universe_version_id=None, quality_report_ids=(),
        derived_series_keys=None, latency_model=None, parent_dataset_version_id=None, created_at=None,
    )

    # DSV-R1-10: 通过 PlatformDataService 获取绑定身份的只读视图
    pds = PlatformDataService(st, config_version_id="cfg_v1", dataset_service=svc)
    ro = pds.create_dataset_research_view(actor_identity="agent_h", actor_role=ActorRole.HUNTER_AGENT)
    with pytest.raises(SecurityViolationError):
        ro.query_dataset_as_of(dataset_version_id="dsv_ho_r1", decision_time=t1 + timedelta(minutes=5))

    # DSV-R1-11/12: 模拟业务事务回滚，独立审计库仍保留记录，且 request_time != simulated_decision_time
    sim_dt = datetime(2026, 12, 1, 8, 5, tzinfo=timezone.utc)
    biz_db = tmp_path / "biz.sqlite"
    bcon = sqlite3.connect(str(biz_db))
    bcon.execute("CREATE TABLE biz (id INTEGER)")
    bcon.execute("BEGIN")
    bcon.execute("INSERT INTO biz VALUES (1)")
    svc.query_dataset_as_of(
        dataset_version_id="dsv_ho_r1", decision_time=sim_dt,
        actor_role=ActorRole.VALIDATION_RUNNER, actor_identity="val_run_1",
    )
    bcon.rollback()
    bcon.close()
    evs = HoldoutAccessAuditor(aud.db_path).list_events(actor_role=ActorRole.SYSTEM_CORE)
    allow_ev = [e for e in evs if e.decision == "ALLOW"][0]
    assert allow_ev.simulated_decision_time == sim_dt
    assert allow_ev.request_time != sim_dt

    # DSV-R1-13: 真实 SQLite BEFORE INSERT TRIGGER 故障阻止暴露受保护数据
    acon = sqlite3.connect(str(aud.db_path))
    acon.execute("CREATE TRIGGER fail_audit BEFORE INSERT ON holdout_access_audit BEGIN SELECT RAISE(ABORT, 'audit locked'); END;")
    acon.commit()
    acon.close()
    with pytest.raises(HoldoutAuditWriteError):
        svc.query_dataset_as_of(
            dataset_version_id="dsv_ho_r1", decision_time=sim_dt,
            actor_role=ActorRole.VALIDATION_RUNNER, actor_identity="val_run_1",
        )


def test_dsv_r1_15_16_17_quality_diagnostic_reject_partial_and_tamper(tmp_path: Path) -> None:
    """DSV-R1-15/16/17: 拒绝离线诊断报告、多序列部分覆盖标未验证、报告摘要被改失败。"""
    st, ing, _, qs, vs, _, _, svc = _make_env(tmp_path, "r1_qr_full")
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t1 + timedelta(seconds=5))
    mon = DataQualityMonitor()
    diag_rep = mon.evaluate_realtime_snapshot(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        last_event_time=t0, last_heartbeat_time=t0, current_spread_bps=Decimal("2"),
        historical_samples=[], now=t1, data_type="ohlcv", quality_store=qs,
    )
    spec_ohlcv = DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")
    spec_mark = DatasetSeriesSpec("binance", "perp", "BTCUSDT", "mark_price", "snapshot")
    with pytest.raises(DataContractError, match="DSV-R1-15|DSV-16"):
        svc.freeze_dataset(
            dataset_version_id="dsv_diag_bad", dataset_name="d", dataset_purpose="p",
            data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
            query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=t1 + timedelta(minutes=5),
            data_cutoff=t1 + timedelta(minutes=5), window_start=t0, window_end=t1,
            series_specs=[spec_ohlcv], quality_report_ids=[diag_rep.report_id],
            actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
        )

    # 多序列仅评估 BTCUSDT ohlcv，未评估 mark_price 必须记入 unverified_series_keys
    real_rep = mon.evaluate_partition_from_store(
        st, exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t1, decision_time=t1 + timedelta(minutes=5),
        actor_role=ActorRole.STRATEGIST_AGENT, quality_store=qs,
    )
    svc.freeze_dataset(
        dataset_version_id="dsv_partial_qr", dataset_name="pq", dataset_purpose="p",
        data_qualification=DataQualification.EXPLORATORY_RESEARCH, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=t1 + timedelta(minutes=5),
        data_cutoff=t1 + timedelta(minutes=5), window_start=t0, window_end=t1,
        series_specs=[spec_ohlcv, spec_mark], quality_report_ids=[real_rep.report_id],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    _, mf = vs.load_verified_manifest("dsv_partial_qr", verify_quality_store=qs)
    assert "EXCHANGE_NATIVE|binance|perp|BTCUSDT|mark_price|snapshot" in mf.unverified_series_keys

    # 删除已绑定质量报告 -> verify_quality_store 必须失败
    qcon = sqlite3.connect(str(qs.db_path))
    qcon.execute("DELETE FROM quality_reports WHERE report_id = ?", [real_rep.report_id])
    qcon.commit()
    qcon.close()
    with pytest.raises(DataContractError, match="DSV-R1-17"):
        vs.load_verified_manifest("dsv_partial_qr", verify_quality_store=qs)


def test_dsv_r1_18_19_21_24_25_attribution_universe_subprocess_and_cashflow(tmp_path: Path) -> None:
    """DSV-R1-18/19/21/24/25: 逐记录文件归属、无关窗口外文件隔离、绑定资产池防替换、新进程全字段复现、Funding/Mark 互操作。"""
    st, ing, _, _, vs, uni, _, svc = _make_env(tmp_path, "r1_full_e2e")
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    t_old = t0 - timedelta(hours=5)

    # 窗口外无关文件
    _ingest_ohlcv(ing, event_time=t_old, close="89500", rx=t_old + timedelta(hours=1, seconds=5))
    # 窗口内三修订（分别写入独立 Parquet 文件）
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t1 + timedelta(seconds=5))
    _ingest_ohlcv(ing, event_time=t0, close="90200", rx=t1 + timedelta(seconds=15))
    _ingest_ohlcv(ing, event_time=t0, close="90300", rx=t1 + timedelta(seconds=25))

    # Funding + Mark v1/v2
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "funding_rate", "timeframe": "8h", "event_time": t0, "available_time": t0,
            "received_time": t0 + timedelta(seconds=5), "availability_basis": "OBSERVED_LIVE",
            "data_version": "v1", "is_final": True, "rate_kind": "SETTLED", "funding_rate": Decimal("0.0001"),
        }],
    )
    for px, sec in [("10000", 6), ("10100", 20)]:
        ing.ingest_records(
            exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="mark_price", timeframe="snapshot",
            records=[{
                "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
                "data_type": "mark_price", "timeframe": "snapshot", "event_time": t0, "available_time": t0,
                "received_time": t0 + timedelta(seconds=sec), "availability_basis": "OBSERVED_LIVE",
                "data_version": "v1", "is_final": True, "mark_price": Decimal(px),
            }],
        )

    # 资产池 A
    uni.register_version(
        asset_universe_version_id="uni_A", universe_name="u", rule_version="r1",
        entries=[AssetUniverseEntry("binance", "perp", "BTCUSDT", "BN:P:BTCUSDT", t0 - timedelta(days=1), None, t0 - timedelta(days=1), "LISTED", "ELIGIBLE", "core", "fix", "r1")],
        created_at=t0, created_by="sys",
    )
    rec = svc.freeze_dataset(
        dataset_version_id="dsv_e2e_r1", dataset_name="e2e", dataset_purpose="repro",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=t1 + timedelta(minutes=1),
        data_cutoff=t1 + timedelta(minutes=1), window_start=t0, window_end=t1,
        series_specs=[
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h"),
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "funding_rate", "8h"),
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "mark_price", "snapshot"),
        ],
        asset_universe_version_id="uni_A",
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    _, mf = vs.load_verified_manifest("dsv_e2e_r1")
    ohlcv_entries = [e for e in mf.records if e.data_type == "ohlcv"]
    assert len(ohlcv_entries) == 3
    # DSV-R1-18: 三条 OHLCV 修订分别归属 3 个不同的 Parquet 文件
    assert len({e.file_path for e in ohlcv_entries}) == 3
    # DSV-R1-19: 窗口外 t_old 所在文件不在 file_refs 中
    assert len([f for f in mf.file_refs if "ohlcv" in f.file_path]) == 3

    # DSV-R1-21: 绑定资产池查询
    bound_u = svc.query_bound_universe_as_of(dataset_version_id="dsv_e2e_r1", as_of_time=t0)
    assert [e.symbol for e in bound_u] == ["BTCUSDT"]

    # DSV-R1-25: 冻结记录与正式 FundingCashflowCalculator.apply_verified_settlement() 互操作
    f_rows = svc.query_dataset_as_of(dataset_version_id="dsv_e2e_r1", decision_time=t0 + timedelta(seconds=30), data_type="funding_rate", actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")
    m_v1 = svc.query_dataset_as_of(dataset_version_id="dsv_e2e_r1", decision_time=t0 + timedelta(seconds=10), data_type="mark_price", actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")[0]
    m_v2 = svc.query_dataset_as_of(dataset_version_id="dsv_e2e_r1", decision_time=t0 + timedelta(seconds=30), data_type="mark_price", actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")[0]
    # 剥离数据集附加元数据后直接传入正式费用入口
    clean_f = {k: v for k, v in f_rows[0].items() if k not in {"manifest_digest", "origin_type", "source_file_path"}}
    clean_m1 = {k: v for k, v in m_v1.items() if k not in {"manifest_digest", "origin_type", "source_file_path"}}
    clean_m2 = {k: v for k, v in m_v2.items() if k not in {"manifest_digest", "origin_type", "source_file_path"}}
    calc = FundingCashflowCalculator()
    pos = FundingPositionSnapshot("p_dsv", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
    r1, d1 = calc.apply_verified_settlement(funding_record=clean_f, mark_price_record=clean_m1, position=pos)
    r2, d2 = calc.apply_verified_settlement(funding_record=clean_f, mark_price_record=clean_m2, position=pos)
    assert r1.funding_cashflow == Decimal("-1.00") and d1 == Decimal("-1.00")
    assert r2.funding_cashflow == Decimal("-1.01") and d2 == Decimal("-0.01")

    # DSV-R1-24: 新进程逐字段复现校验
    local_row = svc.query_dataset_as_of(dataset_version_id="dsv_e2e_r1", decision_time=t1 + timedelta(seconds=30), data_type="ohlcv", actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")[0]
    sub_script = f"""
import json
from datetime import datetime, timezone
from pathlib import Path
from core.security import ActorRole
from data.datasets import DatasetService, DatasetVersionStore
from data.storage.duckdb_store import DuckDBParquetStore
vs = DatasetVersionStore(Path({str(vs.db_path)!r}))
st = DuckDBParquetStore(Path({str(st.duckdb_path)!r}), Path({str(st.parquet_root)!r}))
svc = DatasetService(version_store=vs, market_store=st)
row = svc.query_dataset_as_of(
    dataset_version_id='dsv_e2e_r1',
    decision_time=datetime.fromisoformat({(t1 + timedelta(seconds=30)).isoformat()!r}),
    data_type='ohlcv', actor_role=ActorRole.STRATEGIST_AGENT, actor_identity='s',
)[0]
print(json.dumps({{
    'symbol': row['symbol'],
    'close': str(row['close']),
    'revision_id': row['revision_id'],
    'content_hash': row['content_hash'],
    'manifest_digest': row['manifest_digest'],
    'available_time': row['available_time'].isoformat(),
    'received_time': row['received_time'].isoformat(),
}}))
"""
    proc = subprocess.run([sys.executable, "-c", sub_script], capture_output=True, text=True, check=True)
    remote_row = json.loads(proc.stdout.strip())
    assert remote_row["symbol"] == local_row["symbol"]
    assert remote_row["close"] == str(local_row["close"])
    assert remote_row["revision_id"] == local_row["revision_id"]
    assert remote_row["content_hash"] == local_row["content_hash"]
    assert remote_row["manifest_digest"] == rec.manifest_digest
    assert remote_row["available_time"] == local_row["available_time"].isoformat()
    assert remote_row["received_time"] == local_row["received_time"].isoformat()
