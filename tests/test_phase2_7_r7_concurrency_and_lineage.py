"""PHASE 2.7 R7 工作包 B（3.1–3.4）判别性并发、同修订多观察与血缘负向验收测试。"""

from __future__ import annotations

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
    DataQualification,
    DatasetLifecycleStatus,
    DatasetManifest,
    DatasetOriginType,
    DatasetSeriesSpec,
    DatasetService,
    DatasetVersionStore,
    ManifestRecordEntry,
)
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode


def _make_env(tmp_path: Path, name: str, clock_fn=None):
    st = DuckDBParquetStore(tmp_path / f"{name}.duckdb", tmp_path / f"pq_{name}")
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(st)
    agg = AggregationService(st, clock_fn=clock_fn)
    vs = DatasetVersionStore(tmp_path / f"dsv_{name}.sqlite")
    svc = DatasetService(
        version_store=vs,
        market_store=st,
        derived_store=agg.derived_store,
    )
    return st, ing, agg, vs, svc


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
) -> None:
    ing.ingest_records(
        exchange="binance",
        market_type="perp",
        symbol=symbol,
        data_type="ohlcv",
        timeframe="1h",
        records=[
            {
                "source": "offline_fixture",
                "exchange": "binance",
                "market_type": "perp",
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


def test_r7_3_1_native_mid_read_interleaving_forbids_a1_b2(tmp_path: Path) -> None:
    """R7 3.1: 冻结读完 A1 后暂停，独立写入 A2/B2，恢复继续读 B，真实水位检测重试，绝不出现 A1+B2。"""
    st, ing, _, _, svc = _make_env(tmp_path, "r7_mid_read")
    t0 = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    cutoff = t1 + timedelta(minutes=1)
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t1 + timedelta(seconds=5), symbol="BTCUSDT")
    _ingest_ohlcv(ing, event_time=t0, open_px="3000", high_px="3100", low_px="2900", close="3010", rx=t1 + timedelta(seconds=5), symbol="ETHUSDT")

    st2 = DuckDBParquetStore(st.duckdb_path, st.parquet_root)
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st2, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing2 = MarketIngestionService(st2)

    after_a1 = threading.Event()
    writer_done = threading.Event()
    errs: list[Exception] = []

    def writer() -> None:
        if not after_a1.wait(timeout=10):
            errs.append(TimeoutError("writer timed out waiting for A1 read"))
            return
        try:
            _ingest_ohlcv(ing2, event_time=t0, close="90200", rx=t1 + timedelta(seconds=15), symbol="BTCUSDT")
            _ingest_ohlcv(ing2, event_time=t0, open_px="3000", high_px="3100", low_px="2900", close="3020", rx=t1 + timedelta(seconds=15), symbol="ETHUSDT")
        except Exception as exc:
            errs.append(exc)
        finally:
            writer_done.set()

    orig_query = svc.market_store.query_quality_evidence_as_of
    read_calls = 0

    def wrapped_query(*args: Any, **kwargs: Any):
        nonlocal read_calls
        read_calls += 1
        rows = orig_query(*args, **kwargs)
        if read_calls == 1:
            # 确认已真实读完 A1 (BTCUSDT v1) 后暂停，放行写入 A2/B2
            assert kwargs.get("symbol") == "BTCUSDT"
            assert rows[0]["data_version"] == "v1"
            after_a1.set()
            assert writer_done.wait(timeout=10), "writer did not finish during mid-read pause"
        return rows

    svc.market_store.query_quality_evidence_as_of = wrapped_query  # type: ignore[method-assign]
    th = threading.Thread(target=writer, daemon=True)
    th.start()
    try:
        rec = svc.freeze_dataset(
            dataset_version_id="dsv_r7_mid_read",
            dataset_name="mid_read",
            dataset_purpose="interleaving_proof",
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
        svc.market_store.query_quality_evidence_as_of = orig_query  # type: ignore[method-assign]

    assert not th.is_alive()
    assert writer_done.is_set()
    assert not errs
    assert read_calls >= 4  # attempt 0 (A1, B2) + attempt 1 (A2, B2)
    assert rec.status == DatasetLifecycleStatus.FROZEN

    btc = svc.query_dataset_as_of(
        dataset_version_id="dsv_r7_mid_read", decision_time=cutoff, symbol="BTCUSDT",
        actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s",
    )[0]
    eth = svc.query_dataset_as_of(
        dataset_version_id="dsv_r7_mid_read", decision_time=cutoff, symbol="ETHUSDT",
        actor_role=ActorRole.STRATEGIST_AGENT, actor_identity="s",
    )[0]
    assert btc["data_version"] == "v2" and eth["data_version"] == "v2"
    assert str(btc["close"]) == "90200.00000000" and str(eth["close"]) == "3020.00000000"
    assert btc["revision_id"] and eth["revision_id"]


def test_r7_3_2_two_derived_series_real_concurrency_and_new_lineage(tmp_path: Path) -> None:
    """R7 3.2 (DSV-R2-07/08): 两条真实派生序列并发，独立服务发布真实组件修订新血缘 L2，触发真实水位重试并保持一致。"""
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t4 = t0 + timedelta(hours=4)
    clock_box = [t4 + timedelta(seconds=20)]

    st, ing, agg, vs, svc = _make_env(tmp_path, "r7_der_conc", clock_fn=lambda: clock_box[0])
    for h in range(4):
        _ingest_ohlcv(ing, event_time=t0 + timedelta(hours=h), open_px="90000", high_px="91000", low_px="89000", close=str(90100 + h * 100), rx=t0 + timedelta(hours=h + 1, seconds=5), symbol="BTCUSDT")
        _ingest_ohlcv(ing, event_time=t0 + timedelta(hours=h), open_px="3000", high_px="3100", low_px="2900", close=str(3010 + h * 10), rx=t0 + timedelta(hours=h + 1, seconds=5), symbol="ETHUSDT")

    for sym in ("BTCUSDT", "ETHUSDT"):
        agg.materialize_derived_bars(
            exchange="binance", market_type="perp", symbol=sym,
            source_timeframe="1h", target_timeframe="4h",
            decision_time=t4 + timedelta(seconds=10), actor_role=ActorRole.SYSTEM_CORE,
            start_time=t0, end_time=t4, strict=True,
        )

    st2 = DuckDBParquetStore(st.duckdb_path, st.parquet_root)
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st2, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing2 = MarketIngestionService(st2)
    agg2 = AggregationService(st2, clock_fn=lambda: t4 + timedelta(seconds=45))

    pause_ev = threading.Event()
    writer_done = threading.Event()
    errs: list[Exception] = []

    def writer() -> None:
        if not pause_ev.wait(timeout=10):
            errs.append(TimeoutError("derived writer timed out"))
            return
        try:
            # 修订第 2 根 1h K线 close（不改 4h OHLCV），产出真实 L2 新血缘
            _ingest_ohlcv(ing2, event_time=t0 + timedelta(hours=1), open_px="90000", high_px="91000", low_px="89000", close="90250", rx=t4 + timedelta(seconds=30), symbol="BTCUSDT")
            _ingest_ohlcv(ing2, event_time=t0 + timedelta(hours=1), open_px="3000", high_px="3100", low_px="2900", close="3025", rx=t4 + timedelta(seconds=30), symbol="ETHUSDT")
            for sym in ("BTCUSDT", "ETHUSDT"):
                agg2.materialize_derived_bars(
                    exchange="binance", market_type="perp", symbol=sym,
                    source_timeframe="1h", target_timeframe="4h",
                    decision_time=t4 + timedelta(seconds=40), actor_role=ActorRole.SYSTEM_CORE,
                    start_time=t0, end_time=t4, strict=True,
                )
        except Exception as exc:
            errs.append(exc)
        finally:
            writer_done.set()

    orig_wm = svc._capture_source_watermarks
    wm_calls = 0

    def wrapped_wm(*args: Any, **kwargs: Any):
        nonlocal wm_calls
        wm_calls += 1
        res = orig_wm(*args, **kwargs)
        if wm_calls == 1:
            pause_ev.set()
            assert writer_done.wait(timeout=10), "derived writer did not complete"
        return res

    svc._capture_source_watermarks = wrapped_wm  # type: ignore[method-assign]
    th = threading.Thread(target=writer, daemon=True)
    th.start()
    cutoff = t4 + timedelta(minutes=2)
    try:
        rec = svc.freeze_dataset(
            dataset_version_id="dsv_r7_der_conc",
            dataset_name="der_conc",
            dataset_purpose="two_derived_conc",
            data_qualification=DataQualification.VERIFIED_PIT,
            data_zone=DataZone.HISTORICAL_RESEARCH,
            query_mode=PITQueryMode.OBSERVED_AS_OF,
            research_as_of=cutoff,
            data_cutoff=cutoff,
            window_start=t0,
            window_end=t4,
            series_specs=[
                DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "4h", origin_type=DatasetOriginType.DERIVED_AGGREGATION, source_timeframe="1h", aggregation_algorithm_version=agg.algorithm_version),
                DatasetSeriesSpec("binance", "perp", "ETHUSDT", "ohlcv", "4h", origin_type=DatasetOriginType.DERIVED_AGGREGATION, source_timeframe="1h", aggregation_algorithm_version=agg.algorithm_version),
            ],
            actor_role=ActorRole.SYSTEM_CORE,
            actor_identity="sys",
        )
    finally:
        th.join(timeout=10)
        svc._capture_source_watermarks = orig_wm  # type: ignore[method-assign]

    assert not th.is_alive()
    assert writer_done.is_set()
    assert not errs
    assert wm_calls >= 3
    assert rec.status == DatasetLifecycleStatus.FROZEN

    _, mf = vs.load_verified_manifest("dsv_r7_der_conc")
    assert len(mf.records) == 2
    for mr in mf.records:
        # 两条派生序列均保留 L1 & L2 两条血缘，且 source_digest 与 lineage_version_id 均发生真实变化
        assert len(mr.lineage_history) == 2
        assert mr.lineage_history[0]["lineage_version_id"] != mr.lineage_history[1]["lineage_version_id"]
        assert mr.lineage_history[0]["source_digest"] != mr.lineage_history[1]["source_digest"]


def test_r7_3_3_dsv_r2_19_same_revision_different_observation_received_time(tmp_path: Path) -> None:
    """R7 3.3 (DSV-R2-19): 相同 event_time/内容/revision_id/content_hash，不同 received_time (08:00:20 与 08:00:02) 真实物理 Parquet 核验。"""
    st, ing, _, vs, svc = _make_env(tmp_path, "r7_same_rev_obs")
    t0 = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    rx_late = t1 + timedelta(seconds=20)
    rx_early = t1 + timedelta(seconds=2)
    cutoff = t1 + timedelta(minutes=2)

    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=rx_late)
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=rx_early)

    svc.freeze_dataset(
        dataset_version_id="dsv_r7_same_rev",
        dataset_name="same_rev_obs",
        dataset_purpose="obs_attribution",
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

    _, mf = DatasetVersionStore(vs.db_path).load_verified_manifest("dsv_r7_same_rev")
    assert len(mf.records) == 2
    assert len({mr.revision_id for mr in mf.records}) == 1
    assert len({mr.content_hash for mr in mf.records}) == 1
    assert {mr.received_time for mr in mf.records} == {rx_early, rx_late}
    mr = mf.records[0]
    assert mr.revision_id and mr.content_hash

    # 直接读取所有已提交物理 Parquet 文件中的真实列，确认相同 (revision_id, content_hash) 保留了真实观察时间 08:00:20 与 08:00:02
    pkey = st.resource_key("binance", "perp", "BTCUSDT", "ohlcv", "1h")
    obs_times: set[datetime] = set()
    for fp in st.index_store.list_committed_files(pkey):
        tbl = pq.read_table(fp, columns=["event_time", "received_time", "revision_id", "content_hash"])
        for ev_t, rx_t, rid, ch in zip(
            tbl["event_time"].to_pylist(),
            tbl["received_time"].to_pylist(),
            tbl["revision_id"].to_pylist(),
            tbl["content_hash"].to_pylist(),
        ):
            if rid == mr.revision_id and ch == mr.content_hash:
                assert ev_t.astimezone(timezone.utc) == t0
                obs_times.add(rx_t.astimezone(timezone.utc))
    assert rx_early in obs_times
    assert rx_late in obs_times


def test_r7_3_4_dsv_r2_21_visible_derived_record_no_visible_lineage_raises_dsv_r1_02(tmp_path: Path) -> None:
    """R7 3.4 (DSV-R2-21): 派生业务记录本身已 PIT 可见，但全部历史血缘均不可见时，正式查询必须命中 DataContractError('DSV-R1-02')。"""
    st, _, _, vs, svc = _make_env(tmp_path, "r7_no_vis_lin")
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t4 = t0 + timedelta(hours=4)
    cutoff = t4 + timedelta(minutes=5)

    entry = ManifestRecordEntry(
        exchange="binance",
        market_type="perp",
        symbol="BTCUSDT",
        data_type="ohlcv",
        timeframe="4h",
        event_time=t0,
        subtype="",
        availability_basis="OBSERVED_LIVE",
        data_version_num=1,
        revision_id="rev_der_test_01",
        content_hash="c" * 64,
        available_time=t4 + timedelta(seconds=10),
        received_time=t4 + timedelta(seconds=10),
        source_publish_time=None,
        is_final=True,
        origin_type=DatasetOriginType.DERIVED_AGGREGATION,
        source_identity="test_fixture",
        source_timeframe="1h",
        aggregation_algorithm_version="mtf_v1",
        lineage_event_id="lin_future_only",
        lineage_available_time=t4 + timedelta(seconds=60),
        lineage_history=(
            {
                "lineage_version_id": "lin_future_only",
                "lineage_available_time": t4 + timedelta(seconds=60),
                "aggregation_algorithm_version": "mtf_v1",
                "source_revision_ids": ["r1"],
                "source_content_hashes": ["h1"],
                "source_digest": "d" * 64,
            },
        ),
        payload_json='{"open":"90000","high":"91000","low":"89000","close":"90400","volume":"40"}',
    )
    mf = DatasetManifest(
        dataset_schema_version="2.7.0",
        dataset_name="no_vis_lin",
        dataset_purpose="negative_lineage_guard",
        data_qualification=DataQualification.VERIFIED_PIT,
        data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode="OBSERVED_AS_OF",
        research_as_of=cutoff,
        data_cutoff=cutoff,
        window_start=t0,
        window_end=t4,
        asset_universe_version_id=None,
        source_identity="test_fixture",
        algorithm_version="mtf_v1",
        assumption_version="v1",
        series_specs=(
            DatasetSeriesSpec(
                "binance", "perp", "BTCUSDT", "ohlcv", "4h",
                origin_type=DatasetOriginType.DERIVED_AGGREGATION,
                source_timeframe="1h",
                aggregation_algorithm_version="mtf_v1",
            ),
        ),
        records=(entry,),
    )
    vs.commit_frozen_manifest(dataset_version_id="dsv_r7_no_vis_lin", manifest=mf, created_at=cutoff, created_by="sys")

    # 业务记录 available_time = t4+10s <= t4+20s（业务可见），但血缘 lineage_available_time = t4+60s > t4+20s（血缘不可见）
    with pytest.raises(DataContractError, match="DSV-R1-02"):
        svc.query_dataset_as_of(
            dataset_version_id="dsv_r7_no_vis_lin",
            decision_time=t4 + timedelta(seconds=20),
            timeframe="4h",
            actor_role=ActorRole.STRATEGIST_AGENT,
            actor_identity="s",
        )
