"""PHASE 2.7 R7 工作包 B（3.5–3.6）扩展新进程全字段复现与 Funding/Mark 真实历史 PIT 顺序验收测试。"""

from __future__ import annotations

import json
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

from core.config_schema import load_and_validate_config_dir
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
)
from data.derivatives import FundingCashflowCalculator, FundingPositionSnapshot
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode
from data.validation import DataQualityMonitor, DataQualityStore


def _make_env(tmp_path: Path, name: str, clock_fn=None):
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    agg = AggregationService(st, clock_fn=clock_fn)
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


def _ingest_ohlcv(ing: MarketIngestionService, *, event_time: datetime, close: str, rx: datetime) -> None:
    ing.ingest_records(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
            "data_type": "ohlcv", "timeframe": "1h", "event_time": event_time, "open_time": event_time,
            "close_time": event_time + timedelta(hours=1), "available_time": event_time + timedelta(hours=1),
            "received_time": rx, "availability_basis": "OBSERVED_LIVE", "data_version": "v1", "is_final": True,
            "open": Decimal("90000"), "high": Decimal("91000"), "low": Decimal("89000"),
            "close": Decimal(close), "volume": Decimal("10"),
        }],
    )


def _seed_full_bundle(tmp_path: Path, name: str):
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    t4 = t0 + timedelta(hours=4)
    cutoff = t4 + timedelta(minutes=2)
    st, ing, agg, qs, vs, uni, svc = _make_env(tmp_path, name, clock_fn=lambda: t4 + timedelta(seconds=20))

    for h, close_px in [(0, "90100"), (1, "90200"), (2, "90300"), (3, "90400")]:
        _ingest_ohlcv(ing, event_time=t0 + timedelta(hours=h), close=close_px, rx=t0 + timedelta(hours=h + 1, seconds=5))
    agg.materialize_derived_bars(
        exchange="binance", market_type="perp", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=t4 + timedelta(seconds=10), actor_role=ActorRole.SYSTEM_CORE,
        start_time=t0, end_time=t4, strict=True,
    )
    # Funding v1 (08:00:05, 0.0001), v2 (08:00:12, 0.0002)
    for rate, sec in [("0.0001", 5), ("0.0002", 12)]:
        ing.ingest_records(
            exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h",
            records=[{
                "source": "offline_fixture", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
                "data_type": "funding_rate", "timeframe": "8h", "event_time": t0, "available_time": t0,
                "received_time": t0 + timedelta(seconds=sec), "availability_basis": "OBSERVED_LIVE",
                "data_version": "v1", "is_final": True, "rate_kind": "SETTLED", "funding_rate": Decimal(rate),
            }],
        )
    # Mark v1 (08:00:06, 10000), v2 (08:00:20, 10100)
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
    q_ohlcv = DataQualityMonitor().evaluate_partition_from_store(
        st, exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t4, decision_time=cutoff,
        actor_role=ActorRole.STRATEGIST_AGENT, quality_store=qs,
    )
    uni.register_version(
        asset_universe_version_id="uni_r7", universe_name="u7", rule_version="rule_r7",
        entries=[AssetUniverseEntry("binance", "perp", "BTCUSDT", "BN:P:BTCUSDT", t0 - timedelta(days=1), None, t0 - timedelta(days=1), "LISTED", "ELIGIBLE", "core", "fix", "rule_r7")],
        created_at=t0, created_by="sys",
    )
    rec = svc.freeze_dataset(
        dataset_version_id="dsv_r7_full", dataset_name="full_r7", dataset_purpose="extended_repro",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t4,
        series_specs=[
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h"),
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "4h", origin_type=DatasetOriginType.DERIVED_AGGREGATION, source_timeframe="1h", aggregation_algorithm_version=agg.algorithm_version),
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "funding_rate", "8h"),
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "mark_price", "snapshot"),
        ],
        quality_report_ids=[q_ohlcv.report_id], asset_universe_version_id="uni_r7",
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    return t0, t4, cutoff, st, agg, qs, vs, uni, svc, rec


def test_r7_3_5_extended_fresh_interpreter_repro_fields(tmp_path: Path) -> None:
    """R7 3.5: 新 Python 解释器逐项比对 content_hash/received_time/available_time/派生血缘组件与 source_digest/资产池绑定与资格。"""
    t0, _, cutoff, st, agg, qs, vs, uni, svc, rec = _seed_full_bundle(tmp_path, "r7_ext_repro")

    def _collect(service: DatasetService, vstore: DatasetVersionStore, qstore: DataQualityStore) -> dict[str, Any]:
        _, mf = vstore.load_verified_manifest("dsv_r7_full", verify_quality_store=qstore)
        o1h = service.query_dataset_as_of(dataset_version_id="dsv_r7_full", decision_time=cutoff, data_type="ohlcv", timeframe="1h", actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")
        d4h = service.query_dataset_as_of(dataset_version_id="dsv_r7_full", decision_time=cutoff, data_type="ohlcv", timeframe="4h", actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")[0]
        f2 = service.query_dataset_as_of(dataset_version_id="dsv_r7_full", decision_time=cutoff, data_type="funding_rate", actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")[0]
        m2 = service.query_dataset_as_of(dataset_version_id="dsv_r7_full", decision_time=cutoff, data_type="mark_price", actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")[0]
        u = service.query_bound_universe_as_of(dataset_version_id="dsv_r7_full", as_of_time=t0)
        comp = d4h["component_revisions"][0]
        return {
            "manifest_digest": mf.manifest_digest,
            "data_qualification": mf.data_qualification.value,
            "native_1h_meta": [
                {
                    "content_hash": r["content_hash"],
                    "received_time": r["received_time"].astimezone(timezone.utc).isoformat() if r.get("received_time") else None,
                    "available_time": r["available_time"].astimezone(timezone.utc).isoformat(),
                    "source_publish_time": r["source_publish_time"].astimezone(timezone.utc).isoformat() if r.get("source_publish_time") else None,
                }
                for r in o1h
            ],
            "derived_4h_content_hash": d4h["content_hash"],
            "derived_4h_source_revision_ids": list(comp["source_revision_ids"]),
            "derived_4h_source_content_hashes": list(comp["source_content_hashes"]),
            "derived_4h_source_digest": comp["source_digest"],
            "funding_v2_meta": {
                "content_hash": f2["content_hash"],
                "received_time": f2["received_time"].astimezone(timezone.utc).isoformat(),
                "available_time": f2["available_time"].astimezone(timezone.utc).isoformat(),
            },
            "mark_v2_meta": {
                "content_hash": m2["content_hash"],
                "received_time": m2["received_time"].astimezone(timezone.utc).isoformat(),
                "available_time": m2["available_time"].astimezone(timezone.utc).isoformat(),
            },
            "universe_version_id": mf.asset_universe_version_id,
            "universe_rule_version": mf.asset_universe_rule_version,
            "universe_eligibility": [e.eligibility_status for e in u],
        }

    baseline = _collect(svc, vs, qs)
    assert baseline["manifest_digest"] == rec.manifest_digest
    assert baseline["universe_version_id"] == "uni_r7"
    assert baseline["universe_rule_version"] == "rule_r7"
    assert baseline["universe_eligibility"] == ["ELIGIBLE"]
    assert len(baseline["derived_4h_source_revision_ids"]) == 4

    sub = f"""
import json
from datetime import datetime, timezone
from pathlib import Path
from core.security import ActorRole
from data.aggregation.store import DerivedBarStore
from data.datasets import AssetUniverseRegistry, DatasetService, DatasetVersionStore
from data.storage.duckdb_store import DuckDBParquetStore
from data.validation import DataQualityStore

t0 = datetime.fromisoformat({t0.isoformat()!r})
cutoff = datetime.fromisoformat({cutoff.isoformat()!r})
vs = DatasetVersionStore(Path({str(vs.db_path)!r}))
st = DuckDBParquetStore(Path({str(st.duckdb_path)!r}), Path({str(st.parquet_root)!r}))
ds = DerivedBarStore(Path({str(agg.derived_store.root_dir)!r}))
qs = DataQualityStore(Path({str(qs.db_path)!r}))
uni = AssetUniverseRegistry(Path({str(uni.db_path)!r}))
svc = DatasetService(version_store=vs, market_store=st, derived_store=ds, quality_store=qs, universe_registry=uni)
_, mf = vs.load_verified_manifest('dsv_r7_full', verify_quality_store=qs)
o1h = svc.query_dataset_as_of(dataset_version_id='dsv_r7_full', decision_time=cutoff, data_type='ohlcv', timeframe='1h', actor_role=ActorRole.STRATEGIST_AGENT, actor_identity='s')
d4h = svc.query_dataset_as_of(dataset_version_id='dsv_r7_full', decision_time=cutoff, data_type='ohlcv', timeframe='4h', actor_role=ActorRole.STRATEGIST_AGENT, actor_identity='s')[0]
f2 = svc.query_dataset_as_of(dataset_version_id='dsv_r7_full', decision_time=cutoff, data_type='funding_rate', actor_role=ActorRole.STRATEGIST_AGENT, actor_identity='s')[0]
m2 = svc.query_dataset_as_of(dataset_version_id='dsv_r7_full', decision_time=cutoff, data_type='mark_price', actor_role=ActorRole.STRATEGIST_AGENT, actor_identity='s')[0]
u = svc.query_bound_universe_as_of(dataset_version_id='dsv_r7_full', as_of_time=t0)
comp = d4h['component_revisions'][0]
print(json.dumps({{
    'manifest_digest': mf.manifest_digest,
    'data_qualification': mf.data_qualification.value,
    'native_1h_meta': [
        {{
            'content_hash': r['content_hash'],
            'received_time': r['received_time'].astimezone(timezone.utc).isoformat() if r.get('received_time') else None,
            'available_time': r['available_time'].astimezone(timezone.utc).isoformat(),
            'source_publish_time': r['source_publish_time'].astimezone(timezone.utc).isoformat() if r.get('source_publish_time') else None,
        }}
        for r in o1h
    ],
    'derived_4h_content_hash': d4h['content_hash'],
    'derived_4h_source_revision_ids': list(comp['source_revision_ids']),
    'derived_4h_source_content_hashes': list(comp['source_content_hashes']),
    'derived_4h_source_digest': comp['source_digest'],
    'funding_v2_meta': {{
        'content_hash': f2['content_hash'],
        'received_time': f2['received_time'].astimezone(timezone.utc).isoformat(),
        'available_time': f2['available_time'].astimezone(timezone.utc).isoformat(),
    }},
    'mark_v2_meta': {{
        'content_hash': m2['content_hash'],
        'received_time': m2['received_time'].astimezone(timezone.utc).isoformat(),
        'available_time': m2['available_time'].astimezone(timezone.utc).isoformat(),
    }},
    'universe_version_id': mf.asset_universe_version_id,
    'universe_rule_version': mf.asset_universe_rule_version,
    'universe_eligibility': [e.eligibility_status for e in u],
}}))
"""
    p = subprocess.run([sys.executable, "-c", sub], capture_output=True, text=True, check=True)
    assert json.loads(p.stdout.strip()) == baseline


def test_r7_3_6_funding_mark_real_historical_pit_order_convergence(tmp_path: Path) -> None:
    """R7 3.6: 真实历史 PIT 顺序 (08:00:10 F1/M1 -> 08:00:15 F2/M1 -> 08:00:25 F2/M2) 与独立顺序均收敛至 -2.02。"""
    t0, _, _, _, _, _, _, _, svc, _ = _seed_full_bundle(tmp_path, "r7_pit_order")
    drop = {"manifest_digest", "origin_type", "source_file_path"}
    pos = FundingPositionSnapshot("p_r7", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")

    def _clean(row: dict[str, Any]) -> dict[str, Any]:
        return {k: v for k, v in row.items() if k not in drop}

    # 顺序 A：真实历史 PIT 时刻独立查询 (08:00:10 / 08:00:15 / 08:00:25)
    calc_hist = FundingCashflowCalculator()
    seq_a = []
    for sec in (10, 15, 25):
        dt = t0 + timedelta(seconds=sec)
        f = svc.query_dataset_as_of(dataset_version_id="dsv_r7_full", decision_time=dt, data_type="funding_rate", actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")[0]
        m = svc.query_dataset_as_of(dataset_version_id="dsv_r7_full", decision_time=dt, data_type="mark_price", actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")[0]
        cf, delta = calc_hist.apply_verified_settlement(funding_record=_clean(f), mark_price_record=_clean(m), position=pos)
        seq_a.append((f["data_version"], m["data_version"], cf.funding_cashflow, delta))

    assert [(fv, mv) for fv, mv, _, _ in seq_a] == [("v1", "v1"), ("v2", "v1"), ("v2", "v2")]
    assert [(cf, dl) for _, _, cf, dl in seq_a] == [
        (Decimal("-1.00"), Decimal("-1.00")),
        (Decimal("-2.00"), Decimal("-1.00")),
        (Decimal("-2.02"), Decimal("-0.02")),
    ]

    # 顺序 B：独立修订顺序 (F1/M1 -> F1/M2 -> F2/M2)，同样收敛至 -2.02
    f1 = svc.query_dataset_as_of(dataset_version_id="dsv_r7_full", decision_time=t0 + timedelta(seconds=10), data_type="funding_rate", actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")[0]
    f2 = svc.query_dataset_as_of(dataset_version_id="dsv_r7_full", decision_time=t0 + timedelta(seconds=25), data_type="funding_rate", actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")[0]
    m1 = svc.query_dataset_as_of(dataset_version_id="dsv_r7_full", decision_time=t0 + timedelta(seconds=10), data_type="mark_price", actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")[0]
    m2 = svc.query_dataset_as_of(dataset_version_id="dsv_r7_full", decision_time=t0 + timedelta(seconds=25), data_type="mark_price", actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s")[0]
    calc_indep = FundingCashflowCalculator()
    r1, d1 = calc_indep.apply_verified_settlement(funding_record=_clean(f1), mark_price_record=_clean(m1), position=pos)
    r2, d2 = calc_indep.apply_verified_settlement(funding_record=_clean(f1), mark_price_record=_clean(m2), position=pos)
    r3, d3 = calc_indep.apply_verified_settlement(funding_record=_clean(f2), mark_price_record=_clean(m2), position=pos)
    assert [(r1.funding_cashflow, d1), (r2.funding_cashflow, d2), (r3.funding_cashflow, d3)] == [
        (Decimal("-1.00"), Decimal("-1.00")),
        (Decimal("-1.01"), Decimal("-0.01")),
        (Decimal("-2.02"), Decimal("-1.01")),
    ]
    assert seq_a[-1][2] == r3.funding_cashflow == Decimal("-2.02")
