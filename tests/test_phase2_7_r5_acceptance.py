"""PHASE 2.7 R5 专项正式集成验收测试（R3 Manifest 兼容、双序列真实并发、新解释器全模块复现）。"""

from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
import threading
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole, DataZone
from data.aggregation.engine import AggregationService
from data.collectors.base import initialize_trusted_data_store
from data.collectors.ingestion import MarketIngestionService
from data.datasets import (
    AssetUniverseEntry,
    AssetUniverseRegistry,
    DataQualification,
    DatasetLifecycleStatus,
    DatasetManifest,
    DatasetOriginType,
    DatasetSeriesSpec,
    DatasetService,
    DatasetVersionStore,
    QualityReportBinding,
    canonical_json_bytes,
    sha256_hex,
)
from data.derivatives import FundingCashflowCalculator, FundingPositionSnapshot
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
    svc = DatasetService(
        version_store=vs,
        market_store=st,
        derived_store=agg.derived_store,
        quality_store=qs,
        universe_registry=uni,
    )
    return st, ing, agg, qs, vs, uni, svc


def _ingest_ohlcv(ing: MarketIngestionService, *, event_time: datetime, close: str, rx: datetime, symbol: str = "BTCUSDT", market_type: str = "perp") -> None:
    ing.ingest_records(
        exchange="binance", market_type=market_type, symbol=symbol, data_type="ohlcv", timeframe="1h",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": market_type, "symbol": symbol,
            "data_type": "ohlcv", "timeframe": "1h", "event_time": event_time, "open_time": event_time,
            "close_time": event_time + timedelta(hours=1), "available_time": event_time + timedelta(hours=1),
            "received_time": rx, "availability_basis": "OBSERVED_LIVE", "data_version": "v1", "is_final": True,
            "open": Decimal("90000"), "high": Decimal("91000"), "low": Decimal("89000"),
            "close": Decimal(close), "volume": Decimal("10"),
        }],
    )


def test_r5_acc_01_r3_manifest_without_input_evidence_digest_reopens_cleanly(tmp_path: Path) -> None:
    """R5 P1-B: 等效 R3 历史 Manifest（无 input_evidence_digest 键）在 R5 中重开不得误报摘要篡改。"""
    t0 = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    vs = DatasetVersionStore(tmp_path / "r3_compat.sqlite")
    qb = QualityReportBinding(
        report_id="dqr_r3", report_content_digest="a" * 64, detector_version="dq_v2",
        threshold_policy_digest="b" * 24, quality_status="HEALTHY", coverage_status="VERIFIED",
        coverage_verified=True, exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h", window_start=t0, window_end=t1,
        completeness_ratio=Decimal("1"), query_mode="OBSERVED_AS_OF",
        trusted_data_zone="Historical Research", effective_cutoff=t1 + timedelta(minutes=5),
        input_evidence_digest=None,
    )
    assert "input_evidence_digest" not in qb.to_canonical_dict()
    mf = DatasetManifest(
        dataset_schema_version="2.7.0", dataset_name="r3_ds", dataset_purpose="compat",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode="OBSERVED_AS_OF", research_as_of=t1 + timedelta(minutes=5),
        data_cutoff=t1 + timedelta(minutes=5), window_start=t0, window_end=t1,
        asset_universe_version_id=None, source_identity="src", algorithm_version="a",
        assumption_version="v1", series_specs=(DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h"),),
        records=(), quality_bindings=(qb,),
    )
    vs.commit_frozen_manifest(dataset_version_id="dsv_r3_legacy", manifest=mf, created_at=t1, created_by="sys")
    rec, loaded = DatasetVersionStore(vs.db_path).load_verified_manifest("dsv_r3_legacy")
    assert rec.manifest_digest == mf.manifest_digest
    assert loaded.quality_bindings[0].input_evidence_digest is None


def test_r5_acc_02_real_two_series_concurrent_native_freeze(tmp_path: Path) -> None:
    """DSV-R2-06/09: 双原生序列 BTC/ETH 真实独立服务并发写入截止内新修订，冻结结果一致且无异常。"""
    st, ing, _, _, vs, _, svc = _make_env(tmp_path, "r5_2ser_conc")
    t0 = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    cutoff = t1 + timedelta(minutes=1)
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t1 + timedelta(seconds=5), symbol="BTCUSDT")
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t1 + timedelta(seconds=5), symbol="ETHUSDT")

    st2 = DuckDBParquetStore(st.duckdb_path, st.parquet_root)
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st2, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing2 = MarketIngestionService(st2)

    ev = threading.Event()
    errs: list[Exception] = []

    def writer() -> None:
        ev.wait(timeout=5)
        try:
            _ingest_ohlcv(ing2, event_time=t0, close="90200", rx=t1 + timedelta(seconds=15), symbol="BTCUSDT")
            _ingest_ohlcv(ing2, event_time=t0, close="90200", rx=t1 + timedelta(seconds=15), symbol="ETHUSDT")
        except Exception as exc:
            errs.append(exc)

    th = threading.Thread(target=writer)
    th.start()
    ev.set()
    rec = svc.freeze_dataset(
        dataset_version_id="dsv_2ser_conc", dataset_name="c2", dataset_purpose="p",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t1,
        series_specs=[
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h"),
            DatasetSeriesSpec("binance", "perp", "ETHUSDT", "ohlcv", "1h"),
        ],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    th.join(timeout=10)
    assert not errs and rec.status == DatasetLifecycleStatus.FROZEN
    btc = svc.query_dataset_as_of(dataset_version_id="dsv_2ser_conc", decision_time=cutoff, symbol="BTCUSDT", actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")[0]
    eth = svc.query_dataset_as_of(dataset_version_id="dsv_2ser_conc", decision_time=cutoff, symbol="ETHUSDT", actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")[0]
    # 一致性断言：不允许出现 BTC v1 + ETH v2 或反之
    assert btc["data_version"] == eth["data_version"]


def test_r5_acc_03_cross_module_quality_digest_and_fresh_interpreter_repro(tmp_path: Path) -> None:
    """DSV-R2-22/23: 同数据集含 OHLCV + Funding + Mark + 匹配 input_evidence_digest 质量报告 + 资产池 + 费用互操作，新进程逐项一致。"""
    st, ing, _, qs, vs, uni, svc = _make_env(tmp_path, "r5_full_repro")
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    cutoff = t1 + timedelta(minutes=2)

    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t1 + timedelta(seconds=5))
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
    mon = DataQualityMonitor()
    q_ohlcv = mon.evaluate_partition_from_store(
        st, exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t1, decision_time=cutoff,
        actor_role=ActorRole.STRATEGIST_AGENT, quality_store=qs,
    )
    assert len(q_ohlcv.input_evidence_digest) == 64

    uni.register_version(
        asset_universe_version_id="uni_r5", universe_name="u", rule_version="r1",
        entries=[AssetUniverseEntry("binance", "perp", "BTCUSDT", "BN:P:BTCUSDT", t0 - timedelta(days=1), None, t0 - timedelta(days=1), "LISTED", "ELIGIBLE", "core", "fix", "r1")],
        created_at=t0, created_by="sys",
    )
    rec = svc.freeze_dataset(
        dataset_version_id="dsv_r5_full", dataset_name="full", dataset_purpose="repro",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t1,
        series_specs=[
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h"),
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "funding_rate", "8h"),
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "mark_price", "snapshot"),
        ],
        quality_report_ids=[q_ohlcv.report_id],
        asset_universe_version_id="uni_r5",
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )

    f_row = svc.query_dataset_as_of(dataset_version_id="dsv_r5_full", decision_time=cutoff, data_type="funding_rate", actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")[0]
    m_v1 = svc.query_dataset_as_of(dataset_version_id="dsv_r5_full", decision_time=t0 + timedelta(seconds=10), data_type="mark_price", actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")[0]
    m_v2 = svc.query_dataset_as_of(dataset_version_id="dsv_r5_full", decision_time=cutoff, data_type="mark_price", actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")[0]
    drop = {"manifest_digest", "origin_type", "source_file_path"}
    calc = FundingCashflowCalculator()
    pos = FundingPositionSnapshot("p_r5", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
    r1, d1 = calc.apply_verified_settlement(
        funding_record={k: v for k, v in f_row.items() if k not in drop},
        mark_price_record={k: v for k, v in m_v1.items() if k not in drop},
        position=pos,
    )
    r2, d2 = calc.apply_verified_settlement(
        funding_record={k: v for k, v in f_row.items() if k not in drop},
        mark_price_record={k: v for k, v in m_v2.items() if k not in drop},
        position=pos,
    )
    assert r1.funding_cashflow == Decimal("-1.00") and d1 == Decimal("-1.00")
    assert r2.funding_cashflow == Decimal("-1.01") and d2 == Decimal("-0.01")

    sub = f"""
import json
from datetime import datetime
from pathlib import Path
from core.security import ActorRole
from data.datasets import AssetUniverseRegistry, DatasetService, DatasetVersionStore
from data.storage.duckdb_store import DuckDBParquetStore
from data.validation import DataQualityStore

vs = DatasetVersionStore(Path({str(vs.db_path)!r}))
st = DuckDBParquetStore(Path({str(st.duckdb_path)!r}), Path({str(st.parquet_root)!r}))
qs = DataQualityStore(Path({str(qs.db_path)!r}))
uni = AssetUniverseRegistry(Path({str(uni.db_path)!r}))
svc = DatasetService(version_store=vs, market_store=st, quality_store=qs, universe_registry=uni)
_, mf = vs.load_verified_manifest('dsv_r5_full', verify_quality_store=qs)
o = svc.query_dataset_as_of(dataset_version_id='dsv_r5_full', decision_time=datetime.fromisoformat({cutoff.isoformat()!r}), data_type='ohlcv', actor_role=ActorRole.STRATEGIST_AGENT, actor_identity='s')[0]
u = svc.query_bound_universe_as_of(dataset_version_id='dsv_r5_full', as_of_time=datetime.fromisoformat({t0.isoformat()!r}))
print(json.dumps({{
    'manifest_digest': mf.manifest_digest,
    'q_input_digest': mf.quality_bindings[0].input_evidence_digest,
    'ohlcv_close': str(o['close']),
    'universe': [e.symbol for e in u],
}}))
"""
    p = subprocess.run([sys.executable, "-c", sub], capture_output=True, text=True, check=True)
    out = json.loads(p.stdout.strip())
    assert out["manifest_digest"] == rec.manifest_digest
    assert out["q_input_digest"] == q_ohlcv.input_evidence_digest
    assert out["ohlcv_close"] == "90100.00000000"
    assert out["universe"] == ["BTCUSDT"]
