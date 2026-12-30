"""PHASE 2.7 R6 工作包 B — 确定性双序列并发、真实组件修订血缘 PIT、逐条文件归属及全模块新进程复现验收测试。"""

from __future__ import annotations

import json
import subprocess
import sys
import threading
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole, DataZone
from data.aggregation.engine import AggregationService
from data.collectors.base import initialize_trusted_data_store
from data.collectors.ingestion import MarketIngestionService
from data.contracts import DataContractError
from data.datasets import (
    AssetUniverseEntry,
    AssetUniverseRegistry,
    DataQualification,
    DatasetLifecycleStatus,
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


def _ingest_ohlcv(
    ing: MarketIngestionService,
    *,
    event_time: datetime,
    open_px: str = "90000",
    high_px: str = "91000",
    low_px: str = "89000",
    close: str,
    volume: str = "10",
    rx: datetime,
    symbol: str = "BTCUSDT",
    market_type: str = "perp",
) -> None:
    ing.ingest_records(
        exchange="binance",
        market_type=market_type,
        symbol=symbol,
        data_type="ohlcv",
        timeframe="1h",
        records=[
            {
                "source": "offline_fixture",
                "exchange": "binance",
                "market_type": market_type,
                "symbol": symbol,
                "data_type": "ohlcv",
                "timeframe": "1h",
                "event_time": event_time,
                "open_time": event_time,
                "close_time": event_time + timedelta(hours=1),
                "available_time": event_time + timedelta(hours=1),
                "received_time": rx,
                "availability_basis": "OBSERVED_LIVE",
                "data_version": "v1",
                "is_final": True,
                "open": Decimal(open_px),
                "high": Decimal(high_px),
                "low": Decimal(low_px),
                "close": Decimal(close),
                "volume": Decimal(volume),
            }
        ],
    )


def test_r6_dsv_r2_06_09_deterministic_two_series_native_concurrency(tmp_path: Path) -> None:
    """DSV-R2-06/09: 使用 threading.Event 暂停/恢复真实 _capture_source_watermarks，确保不出现 A1+B2 半批快照。"""
    st, ing, _, _, vs, _, svc = _make_env(tmp_path, "r6_det_conc")
    t0 = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    cutoff = t1 + timedelta(minutes=1)
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t1 + timedelta(seconds=5), symbol="BTCUSDT")
    _ingest_ohlcv(ing, event_time=t0, open_px="3000", high_px="3100", low_px="2900", close="3010", rx=t1 + timedelta(seconds=5), symbol="ETHUSDT")

    st2 = DuckDBParquetStore(st.duckdb_path, st.parquet_root)
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st2, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing2 = MarketIngestionService(st2)

    writer_done = threading.Event()
    entered_first_wm = threading.Event()
    errs: list[Exception] = []

    def writer() -> None:
        if not entered_first_wm.wait(timeout=10):
            errs.append(TimeoutError("writer timed out waiting for first watermark capture"))
            return
        try:
            _ingest_ohlcv(ing2, event_time=t0, close="90200", rx=t1 + timedelta(seconds=15), symbol="BTCUSDT")
            _ingest_ohlcv(ing2, event_time=t0, open_px="3000", high_px="3100", low_px="2900", close="3020", rx=t1 + timedelta(seconds=15), symbol="ETHUSDT")
        except Exception as exc:
            errs.append(exc)
        finally:
            writer_done.set()

    orig_capture = svc._capture_source_watermarks
    capture_calls = 0

    def wrapped_capture(*args: Any, **kwargs: Any) -> dict[str, Any]:
        nonlocal capture_calls
        capture_calls += 1
        res = orig_capture(*args, **kwargs)
        if capture_calls == 1:
            # 在第一次真实水位捕获后放行写入线程，并等待写入完成再继续本次读取，必触发 wm_after != wm_before 重试
            entered_first_wm.set()
            assert writer_done.wait(timeout=10), "writer thread did not finish during deterministic pause"
        return res

    svc._capture_source_watermarks = wrapped_capture  # type: ignore[method-assign]

    th = threading.Thread(target=writer, daemon=True)
    th.start()
    try:
        rec = svc.freeze_dataset(
            dataset_version_id="dsv_r6_det_conc",
            dataset_name="det_conc",
            dataset_purpose="concurrency_proof",
            data_qualification=DataQualification.VERIFIED_PIT,
            data_zone=DataZone.HISTORICAL_RESEARCH,
            query_mode=PITQueryMode.OBSERVED_AS_OF,
            research_as_of=cutoff,
            data_cutoff=cutoff,
            window_start=t0,
            window_end=t1,
            series_specs=[
                DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h"),
                DatasetSeriesSpec("binance", "perp", "ETHUSDT", "ohlcv", "1h"),
            ],
            actor_role=ActorRole.SYSTEM_CORE,
            actor_identity="sys",
        )
    finally:
        th.join(timeout=10)
        svc._capture_source_watermarks = orig_capture  # type: ignore[method-assign]

    assert not th.is_alive()
    assert writer_done.is_set()
    assert not errs
    assert capture_calls >= 3  # attempt 0 before/after + attempt 1 before/after
    assert rec.status == DatasetLifecycleStatus.FROZEN

    btc = svc.query_dataset_as_of(
        dataset_version_id="dsv_r6_det_conc",
        decision_time=cutoff,
        symbol="BTCUSDT",
        actor_role=ActorRole.STRATEGIST_AGENT,
        actor_identity="s",
    )[0]
    eth = svc.query_dataset_as_of(
        dataset_version_id="dsv_r6_det_conc",
        decision_time=cutoff,
        symbol="ETHUSDT",
        actor_role=ActorRole.STRATEGIST_AGENT,
        actor_identity="s",
    )[0]
    # 绝不允许出现 A1+B2 或 A2+B1，且在重试后应一致取得 v2
    assert btc["data_version"] == "v2"
    assert eth["data_version"] == "v2"
    assert str(btc["close"]) == "90200.00000000"
    assert str(eth["close"]) == "3020.00000000"


def test_r6_dsv_r2_08_20_21_real_component_revision_lineage_pit(tmp_path: Path) -> None:
    """DSV-R2-08/20/21: 修订中间 1h K线 close（不改 4h OHLCV），真实 AggregationService 产出 L1->L2 血缘并按 PIT 正确选择。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t4 = t0 + timedelta(hours=4)
    clock_box = [t4 + timedelta(seconds=20)]

    st, ing, agg, _, vs, _, svc = _make_env(tmp_path, "r6_lin_pit", clock_fn=lambda: clock_box[0])
    # 4 根 1h 正式 K 线
    _ingest_ohlcv(ing, event_time=t0 + timedelta(hours=0), open_px="90000", high_px="90500", low_px="89500", close="90100", volume="10", rx=t0 + timedelta(hours=1, seconds=5))
    _ingest_ohlcv(ing, event_time=t0 + timedelta(hours=1), open_px="90100", high_px="90600", low_px="89600", close="90200", volume="10", rx=t0 + timedelta(hours=2, seconds=5))
    _ingest_ohlcv(ing, event_time=t0 + timedelta(hours=2), open_px="90200", high_px="90700", low_px="89700", close="90300", volume="10", rx=t0 + timedelta(hours=3, seconds=5))
    _ingest_ohlcv(ing, event_time=t0 + timedelta(hours=3), open_px="90300", high_px="91000", low_px="89000", close="90400", volume="10", rx=t0 + timedelta(hours=4, seconds=5))

    t_l1 = t4 + timedelta(seconds=20)
    clock_box[0] = t_l1
    res1 = agg.materialize_derived_bars(
        exchange="binance",
        market_type="perp",
        symbol="BTCUSDT",
        source_timeframe="1h",
        target_timeframe="4h",
        decision_time=t4 + timedelta(seconds=10),
        actor_role=ActorRole.SYSTEM_CORE,
        start_time=t0,
        end_time=t4,
        strict=True,
    )
    assert len(res1) == 1 and res1[0].record is not None

    # 修订中间第 2 根 1h K线 close（不改变 4h open/high/low/close/volume）
    _ingest_ohlcv(ing, event_time=t0 + timedelta(hours=1), open_px="90100", high_px="90600", low_px="89600", close="90250", volume="10", rx=t4 + timedelta(seconds=30))
    t_l2 = t4 + timedelta(seconds=45)
    clock_box[0] = t_l2
    res2 = agg.materialize_derived_bars(
        exchange="binance",
        market_type="perp",
        symbol="BTCUSDT",
        source_timeframe="1h",
        target_timeframe="4h",
        decision_time=t4 + timedelta(seconds=40),
        actor_role=ActorRole.SYSTEM_CORE,
        start_time=t0,
        end_time=t4,
        strict=True,
    )
    assert len(res2) == 1 and res2[0].record is not None

    cutoff = t4 + timedelta(minutes=2)
    rec = svc.freeze_dataset(
        dataset_version_id="dsv_r6_lin",
        dataset_name="lin",
        dataset_purpose="lineage_pit",
        data_qualification=DataQualification.VERIFIED_PIT,
        data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
        research_as_of=cutoff,
        data_cutoff=cutoff,
        window_start=t0,
        window_end=t4,
        series_specs=[
            DatasetSeriesSpec(
                "binance",
                "perp",
                "BTCUSDT",
                "ohlcv",
                "4h",
                origin_type=DatasetOriginType.DERIVED_AGGREGATION,
                source_timeframe="1h",
                aggregation_algorithm_version=agg.algorithm_version,
            )
        ],
        actor_role=ActorRole.SYSTEM_CORE,
        actor_identity="sys",
    )
    assert rec.status == DatasetLifecycleStatus.FROZEN

    _, mf = vs.load_verified_manifest("dsv_r6_lin")
    drec = mf.records[0]
    assert len(drec.lineage_history) == 2
    l1_ev, l2_ev = drec.lineage_history[0], drec.lineage_history[1]
    assert l1_ev["lineage_version_id"] != l2_ev["lineage_version_id"]
    assert l1_ev["source_digest"] != l2_ev["source_digest"]
    assert l1_ev["source_revision_ids"] != l2_ev["source_revision_ids"]
    assert l1_ev["source_content_hashes"] != l2_ev["source_content_hashes"]

    # 无可见血缘截止时间不得返回未来派生记录或未来血缘
    early_rows = svc.query_dataset_as_of(
        dataset_version_id="dsv_r6_lin",
        decision_time=t_l1 - timedelta(seconds=1),
        timeframe="4h",
        actor_role=ActorRole.STRATEGIST_AGENT,
        actor_identity="s",
    )
    assert early_rows == []

    # 历史时点选择 L1，最新时点选择 L2（且 4h OHLCV 数值完全一致）
    q1 = svc.query_dataset_as_of(
        dataset_version_id="dsv_r6_lin",
        decision_time=t_l1 + timedelta(seconds=1),
        timeframe="4h",
        actor_role=ActorRole.STRATEGIST_AGENT,
        actor_identity="s",
    )[0]
    q2 = svc.query_dataset_as_of(
        dataset_version_id="dsv_r6_lin",
        decision_time=t_l2 + timedelta(seconds=1),
        timeframe="4h",
        actor_role=ActorRole.STRATEGIST_AGENT,
        actor_identity="s",
    )[0]
    assert Decimal(str(q1["close"])) == Decimal(str(q2["close"])) == Decimal("90400")
    assert q1["lineage_event_id"] == l1_ev["lineage_version_id"]
    assert q2["lineage_event_id"] == l2_ev["lineage_version_id"]
    assert q1["lineage_event_id"] != q2["lineage_event_id"]


def test_r6_dsv_r2_19_reopened_per_record_attribution_and_parquet_files(tmp_path: Path) -> None:
    """DSV-R2-19: 重开后逐条核对 event_time/received_time/revision_id/content_hash 及真实物理 Parquet 文件归属。"""
    st, ing, _, _, vs, _, svc = _make_env(tmp_path, "r6_attr")
    t0 = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    cutoff = t1 + timedelta(minutes=2)
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t1 + timedelta(seconds=5))
    _ingest_ohlcv(ing, event_time=t0, close="90200", rx=t1 + timedelta(seconds=15))

    svc.freeze_dataset(
        dataset_version_id="dsv_r6_attr",
        dataset_name="attr",
        dataset_purpose="file_attribution",
        data_qualification=DataQualification.VERIFIED_PIT,
        data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
        research_as_of=cutoff,
        data_cutoff=cutoff,
        window_start=t0,
        window_end=t1,
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE,
        actor_identity="sys",
    )

    vs2 = DatasetVersionStore(vs.db_path)
    _, mf = vs2.load_verified_manifest("dsv_r6_attr")
    assert len(mf.records) == 2
    seen_revs: set[str] = set()
    for mr in mf.records:
        assert mr.event_time == t0
        assert mr.received_time is not None
        assert mr.revision_id and mr.content_hash
        assert mr.file_path is not None
        p = Path(mr.file_path)
        assert p.is_file()
        table = pq.read_table(p, columns=["revision_id", "content_hash"])
        pairs = set(zip(table["revision_id"].to_pylist(), table["content_hash"].to_pylist()))
        assert (mr.revision_id, mr.content_hash) in pairs
        seen_revs.add(mr.revision_id)
    assert len(seen_revs) == 2


def test_r6_dsv_r2_22_23_full_cross_module_fresh_interpreter_repro(tmp_path: Path) -> None:
    """DSV-R2-22/23: 单数据集含 Native OHLCV + 真实 Derived 4h + Funding v1/v2 + Mark v1/v2 + 质量报告 + 资产池 + 费用互操作，全新 Python 解释器逐项比对。"""
    t0 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    t4 = t0 + timedelta(hours=4)
    clock_box = [t4 + timedelta(seconds=20)]
    st, ing, agg, qs, vs, uni, svc = _make_env(tmp_path, "r6_full_repro", clock_fn=lambda: clock_box[0])

    # 4 根 1h 原生 K线 + 真实派生 4h K线
    for h, close_px in [(0, "90100"), (1, "90200"), (2, "90300"), (3, "90400")]:
        _ingest_ohlcv(
            ing,
            event_time=t0 + timedelta(hours=h),
            close=close_px,
            rx=t0 + timedelta(hours=h + 1, seconds=5),
        )
    agg.materialize_derived_bars(
        exchange="binance",
        market_type="perp",
        symbol="BTCUSDT",
        source_timeframe="1h",
        target_timeframe="4h",
        decision_time=t4 + timedelta(seconds=10),
        actor_role=ActorRole.SYSTEM_CORE,
        start_time=t0,
        end_time=t4,
        strict=True,
    )

    # Funding v1 & v2
    for rate, sec in [("0.0001", 5), ("0.0002", 12)]:
        ing.ingest_records(
            exchange="binance",
            market_type="perp",
            symbol="BTCUSDT",
            data_type="funding_rate",
            timeframe="8h",
            records=[
                {
                    "source": "offline_fixture",
                    "exchange": "binance",
                    "market_type": "perp",
                    "symbol": "BTCUSDT",
                    "data_type": "funding_rate",
                    "timeframe": "8h",
                    "event_time": t0,
                    "available_time": t0,
                    "received_time": t0 + timedelta(seconds=sec),
                    "availability_basis": "OBSERVED_LIVE",
                    "data_version": "v1",
                    "is_final": True,
                    "rate_kind": "SETTLED",
                    "funding_rate": Decimal(rate),
                }
            ],
        )

    # Mark v1 & v2
    for px, sec in [("10000", 6), ("10100", 20)]:
        ing.ingest_records(
            exchange="binance",
            market_type="perp",
            symbol="BTCUSDT",
            data_type="mark_price",
            timeframe="snapshot",
            records=[
                {
                    "source": "offline_fixture",
                    "exchange": "binance",
                    "market_type": "perp",
                    "symbol": "BTCUSDT",
                    "data_type": "mark_price",
                    "timeframe": "snapshot",
                    "event_time": t0,
                    "available_time": t0,
                    "received_time": t0 + timedelta(seconds=sec),
                    "availability_basis": "OBSERVED_LIVE",
                    "data_version": "v1",
                    "is_final": True,
                    "mark_price": Decimal(px),
                }
            ],
        )

    cutoff = t4 + timedelta(minutes=2)
    q_ohlcv = DataQualityMonitor().evaluate_partition_from_store(
        st,
        exchange="binance",
        market_type="perp",
        symbol="BTCUSDT",
        data_type="ohlcv",
        timeframe="1h",
        window_start=t0,
        window_end=t4,
        decision_time=cutoff,
        actor_role=ActorRole.STRATEGIST_AGENT,
        quality_store=qs,
    )
    uni.register_version(
        asset_universe_version_id="uni_r6",
        universe_name="u6",
        rule_version="r1",
        entries=[
            AssetUniverseEntry(
                "binance",
                "perp",
                "BTCUSDT",
                "BN:P:BTCUSDT",
                t0 - timedelta(days=1),
                None,
                t0 - timedelta(days=1),
                "LISTED",
                "ELIGIBLE",
                "core",
                "fix",
                "r1",
            )
        ],
        created_at=t0,
        created_by="sys",
    )

    rec = svc.freeze_dataset(
        dataset_version_id="dsv_r6_full",
        dataset_name="full_r6",
        dataset_purpose="cross_module_repro",
        data_qualification=DataQualification.VERIFIED_PIT,
        data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
        research_as_of=cutoff,
        data_cutoff=cutoff,
        window_start=t0,
        window_end=t4,
        series_specs=[
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h"),
            DatasetSeriesSpec(
                "binance",
                "perp",
                "BTCUSDT",
                "ohlcv",
                "4h",
                origin_type=DatasetOriginType.DERIVED_AGGREGATION,
                source_timeframe="1h",
                aggregation_algorithm_version=agg.algorithm_version,
            ),
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "funding_rate", "8h"),
            DatasetSeriesSpec("binance", "perp", "BTCUSDT", "mark_price", "snapshot"),
        ],
        quality_report_ids=[q_ohlcv.report_id],
        asset_universe_version_id="uni_r6",
        actor_role=ActorRole.SYSTEM_CORE,
        actor_identity="sys",
    )

    def _collect(service: DatasetService, vstore: DatasetVersionStore, qstore: DataQualityStore) -> dict[str, Any]:
        _, mf = vstore.load_verified_manifest("dsv_r6_full", verify_quality_store=qstore)
        o1h = service.query_dataset_as_of(
            dataset_version_id="dsv_r6_full", decision_time=cutoff, data_type="ohlcv", timeframe="1h",
            actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s",
        )
        d4h = service.query_dataset_as_of(
            dataset_version_id="dsv_r6_full", decision_time=cutoff, data_type="ohlcv", timeframe="4h",
            actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s",
        )[0]
        f1 = service.query_dataset_as_of(
            dataset_version_id="dsv_r6_full", decision_time=t0 + timedelta(seconds=10), data_type="funding_rate",
            actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s",
        )[0]
        f2 = service.query_dataset_as_of(
            dataset_version_id="dsv_r6_full", decision_time=cutoff, data_type="funding_rate",
            actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s",
        )[0]
        m1 = service.query_dataset_as_of(
            dataset_version_id="dsv_r6_full", decision_time=t0 + timedelta(seconds=10), data_type="mark_price",
            actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s",
        )[0]
        m2 = service.query_dataset_as_of(
            dataset_version_id="dsv_r6_full", decision_time=cutoff, data_type="mark_price",
            actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s",
        )[0]
        drop = {"manifest_digest", "origin_type", "source_file_path"}
        calc = FundingCashflowCalculator()
        pos = FundingPositionSnapshot("p_r6", t0 - timedelta(minutes=1), Decimal("1"), "LONG", exchange="binance", market_type="perp", symbol="BTCUSDT")
        cf1, dlt1 = calc.apply_verified_settlement(
            funding_record={k: v for k, v in f1.items() if k not in drop},
            mark_price_record={k: v for k, v in m1.items() if k not in drop},
            position=pos,
        )
        cf2, dlt2 = calc.apply_verified_settlement(
            funding_record={k: v for k, v in f1.items() if k not in drop},
            mark_price_record={k: v for k, v in m2.items() if k not in drop},
            position=pos,
        )
        cf3, dlt3 = calc.apply_verified_settlement(
            funding_record={k: v for k, v in f2.items() if k not in drop},
            mark_price_record={k: v for k, v in m2.items() if k not in drop},
            position=pos,
        )
        u = service.query_bound_universe_as_of(dataset_version_id="dsv_r6_full", as_of_time=t0)
        return {
            "manifest_digest": mf.manifest_digest,
            "native_1h_closes": [str(r["close"]) for r in o1h],
            "native_1h_revs": [r["revision_id"] for r in o1h],
            "derived_4h_close": str(d4h["close"]),
            "derived_4h_lineage_id": d4h["lineage_event_id"],
            "funding_versions": [f1["data_version"], f2["data_version"]],
            "funding_rates": [str(f1["funding_rate"]), str(f2["funding_rate"])],
            "mark_versions": [m1["data_version"], m2["data_version"]],
            "mark_prices": [str(m1["mark_price"]), str(m2["mark_price"])],
            "quality_report_id": mf.quality_bindings[0].report_id,
            "quality_input_digest": mf.quality_bindings[0].input_evidence_digest,
            "universe_symbols": [e.symbol for e in u],
            "cashflows": [
                [str(cf1.funding_cashflow), str(dlt1)],
                [str(cf2.funding_cashflow), str(dlt2)],
                [str(cf3.funding_cashflow), str(dlt3)],
            ],
        }

    baseline = _collect(svc, vs, qs)
    assert baseline["manifest_digest"] == rec.manifest_digest
    assert baseline["funding_versions"] == ["v1", "v2"]
    assert baseline["mark_versions"] == ["v1", "v2"]
    assert [[Decimal(x), Decimal(y)] for x, y in baseline["cashflows"]] == [
        [Decimal("-1.00"), Decimal("-1.00")],
        [Decimal("-1.01"), Decimal("-0.01")],
        [Decimal("-2.02"), Decimal("-1.01")],
    ]

    sub = f"""
import json
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from core.security import ActorRole
from data.aggregation.store import DerivedBarStore
from data.datasets import AssetUniverseRegistry, DatasetService, DatasetVersionStore
from data.derivatives import FundingCashflowCalculator, FundingPositionSnapshot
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
_, mf = vs.load_verified_manifest('dsv_r6_full', verify_quality_store=qs)
o1h = svc.query_dataset_as_of(dataset_version_id='dsv_r6_full', decision_time=cutoff, data_type='ohlcv', timeframe='1h', actor_role=ActorRole.STRATEGIST_AGENT, actor_identity='s')
d4h = svc.query_dataset_as_of(dataset_version_id='dsv_r6_full', decision_time=cutoff, data_type='ohlcv', timeframe='4h', actor_role=ActorRole.STRATEGIST_AGENT, actor_identity='s')[0]
f1 = svc.query_dataset_as_of(dataset_version_id='dsv_r6_full', decision_time=t0 + timedelta(seconds=10), data_type='funding_rate', actor_role=ActorRole.STRATEGIST_AGENT, actor_identity='s')[0]
f2 = svc.query_dataset_as_of(dataset_version_id='dsv_r6_full', decision_time=cutoff, data_type='funding_rate', actor_role=ActorRole.STRATEGIST_AGENT, actor_identity='s')[0]
m1 = svc.query_dataset_as_of(dataset_version_id='dsv_r6_full', decision_time=t0 + timedelta(seconds=10), data_type='mark_price', actor_role=ActorRole.STRATEGIST_AGENT, actor_identity='s')[0]
m2 = svc.query_dataset_as_of(dataset_version_id='dsv_r6_full', decision_time=cutoff, data_type='mark_price', actor_role=ActorRole.STRATEGIST_AGENT, actor_identity='s')[0]
drop = {{'manifest_digest', 'origin_type', 'source_file_path'}}
calc = FundingCashflowCalculator()
pos = FundingPositionSnapshot('p_r6', t0 - timedelta(minutes=1), Decimal('1'), 'LONG', exchange='binance', market_type='perp', symbol='BTCUSDT')
cf1, dlt1 = calc.apply_verified_settlement(funding_record={{k: v for k, v in f1.items() if k not in drop}}, mark_price_record={{k: v for k, v in m1.items() if k not in drop}}, position=pos)
cf2, dlt2 = calc.apply_verified_settlement(funding_record={{k: v for k, v in f1.items() if k not in drop}}, mark_price_record={{k: v for k, v in m2.items() if k not in drop}}, position=pos)
cf3, dlt3 = calc.apply_verified_settlement(funding_record={{k: v for k, v in f2.items() if k not in drop}}, mark_price_record={{k: v for k, v in m2.items() if k not in drop}}, position=pos)
u = svc.query_bound_universe_as_of(dataset_version_id='dsv_r6_full', as_of_time=t0)
print(json.dumps({{
    'manifest_digest': mf.manifest_digest,
    'native_1h_closes': [str(r['close']) for r in o1h],
    'native_1h_revs': [r['revision_id'] for r in o1h],
    'derived_4h_close': str(d4h['close']),
    'derived_4h_lineage_id': d4h['lineage_event_id'],
    'funding_versions': [f1['data_version'], f2['data_version']],
    'funding_rates': [str(f1['funding_rate']), str(f2['funding_rate'])],
    'mark_versions': [m1['data_version'], m2['data_version']],
    'mark_prices': [str(m1['mark_price']), str(m2['mark_price'])],
    'quality_report_id': mf.quality_bindings[0].report_id,
    'quality_input_digest': mf.quality_bindings[0].input_evidence_digest,
    'universe_symbols': [e.symbol for e in u],
    'cashflows': [[str(cf1.funding_cashflow), str(dlt1)], [str(cf2.funding_cashflow), str(dlt2)], [str(cf3.funding_cashflow), str(dlt3)]],
}}))
"""
    p = subprocess.run([sys.executable, "-c", sub], capture_output=True, text=True, check=True)
    reproduced = json.loads(p.stdout.strip())
    assert reproduced == baseline
