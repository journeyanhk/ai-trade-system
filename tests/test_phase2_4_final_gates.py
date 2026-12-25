"""PHASE 2.4 FINAL LIMITED ACCEPTANCE GATES regression matrix (MTF-FINAL-01 ~ MTF-FINAL-06)."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole, DataZone
from data.aggregation import AggregationService, OHLCVAggregator, TimeframeSpec
from data.aggregation.store import DerivedBarStore, make_derived_series_key
from data.collectors.base import initialize_trusted_data_store
from data.collectors.ingestion import MarketIngestionService
from data.contracts import DataConflictError, DataContractError, TIMEFRAME_SECONDS, validate_market_row
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode


def _make_bar(
    open_dt: datetime,
    tf: str,
    *,
    o: str = "100",
    h: str = "110",
    l: str = "90",
    c: str = "102",
    v: str = "1",
    qv: str = "100",
    tc: int = 10,
    rx: datetime | None = None,
    avail: datetime | None = None,
    pub: datetime | None = None,
    basis: str = "OBSERVED_LIVE",
    data_version: str = "v1",
) -> dict[str, Any]:
    close_dt = open_dt + timedelta(seconds=TIMEFRAME_SECONDS[tf])
    return validate_market_row(
        "ohlcv",
        {
            "source": "offline_fixture",
            "exchange": "binance",
            "market_type": "spot",
            "symbol": "BTCUSDT",
            "data_type": "ohlcv",
            "timeframe": tf,
            "event_time": open_dt,
            "open_time": open_dt,
            "close_time": close_dt,
            "available_time": avail or close_dt,
            "received_time": rx or (close_dt + timedelta(seconds=5)),
            "source_publish_time": pub,
            "availability_basis": basis,
            "latency_model_version": None,
            "data_version": data_version,
            "is_final": True,
            "open": Decimal(o),
            "high": Decimal(h),
            "low": Decimal(l),
            "close": Decimal(c),
            "volume": Decimal(v),
            "quote_volume": Decimal(qv),
            "trade_count": tc,
        },
    )


def _setup(tmp_path: Path, name: str, *, clock_fn=None):
    store = DuckDBParquetStore(
        duckdb_path=tmp_path / f"{name}.duckdb",
        parquet_root=tmp_path / f"pq_{name}",
    )
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(store, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return store, MarketIngestionService(store), AggregationService(store, clock_fn=clock_fn)


def test_mtf_final_01_single_source_snapshot_no_mixed_state(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    cur_t = [datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc)]
    store, ing, svc = _setup(tmp_path, "f01", clock_fn=lambda: cur_t[0])

    # Native A (v1, high=110) visible at 04:30
    for i in range(4):
        rx = datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc) if i == 3 else (t0 + timedelta(hours=i + 1, seconds=5))
        ing.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            data_type="ohlcv", timeframe="1h",
            records=[_make_bar(t0 + timedelta(hours=i), "1h", h="110", rx=rx)],
        )

    t1_computed = threading.Event()
    t2_published = threading.Event()
    orig_compute = svc.compute_as_of
    q_calls = [0]
    orig_query = store.query_point_in_time

    def _counting_query(*args, **kwargs):
        q_calls[0] += 1
        return orig_query(*args, **kwargs)

    store.query_point_in_time = _counting_query  # type: ignore[assignment]

    def _sync_compute(*args, **kwargs):
        res = orig_compute(*args, **kwargs)
        if threading.current_thread().name == "T1":
            t1_computed.set()
            t2_published.wait(timeout=5)
        return res

    svc.compute_as_of = _sync_compute  # type: ignore[assignment]
    outcomes: dict[str, str] = {}

    def _run_t1():
        try:
            svc.materialize_derived_bars(
                exchange="binance", market_type="spot", symbol="BTCUSDT",
                source_timeframe="1h", target_timeframe="4h",
                decision_time=datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc),
                actor_role=ActorRole.SYSTEM_CORE,
            )
            outcomes["T1"] = "OK"
        except Exception as exc:
            outcomes["T1"] = type(exc).__name__

    def _run_t2():
        t1_computed.wait(timeout=5)
        # Ingest B/v2 visible at 04:45 (SAME cutoff 05:00!)
        ing.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            data_type="ohlcv", timeframe="1h",
            records=[_make_bar(t0 + timedelta(hours=2), "1h", h="150", rx=datetime(2026, 12, 1, 4, 45, tzinfo=timezone.utc))],
        )
        svc.materialize_derived_bars(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            source_timeframe="1h", target_timeframe="4h",
            decision_time=datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc),
            actor_role=ActorRole.SYSTEM_CORE,
        )
        outcomes["T2"] = "OK"
        t2_published.set()

    t1 = threading.Thread(target=_run_t1, name="T1")
    t2 = threading.Thread(target=_run_t2, name="T2")
    t1.start(); t2.start(); t1.join(); t2.join()

    assert outcomes["T2"] == "OK"
    assert outcomes["T1"] == "DataConflictError"
    pit = svc.query_derived_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 6, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
    )
    assert Decimal(pit[0].record["high"]) == Decimal("150")
    # Also verify stored source_state_json matches the exact revision_ids & content_hashes of B
    con = sqlite3.connect(str(svc.derived_store.db_path))
    row = con.execute("SELECT source_state_json FROM derived_revisions ORDER BY data_version_num DESC LIMIT 1").fetchone()
    con.close()
    assert row and row[0]
    state = json.loads(row[0])
    revs_in_state = tuple(state[k]["revision_id"] for k in sorted(state))
    assert revs_in_state == pit[0].lineage.source_revision_ids


def test_mtf_final_02_source_evidence_integrity_checks(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    bars = [_make_bar(t0 + timedelta(hours=i), "1h") for i in range(4)]
    agg = OHLCVAggregator(TimeframeSpec("1h", "4h"))
    res = agg.aggregate_bucket(target_open=t0, components=bars, data_zone=DataZone.LIVE_OBSERVATION)
    dstore = DerivedBarStore(tmp_path / "derived_f02")
    skey = make_derived_series_key(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv",
        source_timeframe="1h", target_timeframe="4h", availability_basis="OBSERVED_LIVE",
        trusted_data_zone=DataZone.LIVE_OBSERVATION.value, algorithm_version="1.0.0",
    )
    lin_dict = {
        "source_timeframe": res.lineage.source_timeframe,
        "target_timeframe": res.lineage.target_timeframe,
        "source_event_count": res.lineage.source_event_count,
        "expected_component_count": res.lineage.expected_component_count,
        "source_revision_ids": list(res.lineage.source_revision_ids),
        "source_content_hashes": list(res.lineage.source_content_hashes),
        "source_digest": res.lineage.source_digest,
        "aggregation_algorithm_version": res.lineage.aggregation_algorithm_version,
        "aggregation_parameters": dict(res.lineage.aggregation_parameters),
        "aggregation_time": res.lineage.aggregation_time,
        "availability_basis": res.lineage.availability_basis,
        "source_data_zone": res.lineage.source_data_zone,
        "aggregation_run_id": res.lineage.aggregation_run_id,
    }
    good_state = {
        b["event_time"].isoformat(): {
            "data_version_num": int(b["data_version_num"]),
            "received_time": b["received_time"].isoformat(),
            "source_publish_time": None,
            "revision_id": str(b["revision_id"]),
            "content_hash": str(b["content_hash"]),
        }
        for b in bars
    }
    now_t = datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc)

    # 1) source_component_state=None
    with pytest.raises(DataContractError):
        dstore.publish_revision(
            series_key=skey, target_open=t0, target_close=res.target_close,
            record=res.record, lineage_dict=lin_dict, business_hash=res.business_hash,
            source_digest=res.lineage.source_digest, materialized_at=now_t,
            lineage_available_time=now_t, source_component_state=None,
        )
    # 2) missing one slot
    missing_state = dict(good_state)
    missing_state.pop(bars[1]["event_time"].isoformat())
    with pytest.raises(DataContractError):
        dstore.publish_revision(
            series_key=skey, target_open=t0, target_close=res.target_close,
            record=res.record, lineage_dict=lin_dict, business_hash=res.business_hash,
            source_digest=res.lineage.source_digest, materialized_at=now_t,
            lineage_available_time=now_t, source_component_state=missing_state,
        )
    # 3) mismatched revision_id
    bad_rev = {k: dict(v) for k, v in good_state.items()}
    bad_rev[bars[0]["event_time"].isoformat()]["revision_id"] = "tampered-rev"
    with pytest.raises(DataContractError):
        dstore.publish_revision(
            series_key=skey, target_open=t0, target_close=res.target_close,
            record=res.record, lineage_dict=lin_dict, business_hash=res.business_hash,
            source_digest=res.lineage.source_digest, materialized_at=now_t,
            lineage_available_time=now_t, source_component_state=bad_rev,
        )
    # 4) mismatched content_hash
    bad_hash = {k: dict(v) for k, v in good_state.items()}
    bad_hash[bars[0]["event_time"].isoformat()]["content_hash"] = "0" * 64
    with pytest.raises(DataContractError):
        dstore.publish_revision(
            series_key=skey, target_open=t0, target_close=res.target_close,
            record=res.record, lineage_dict=lin_dict, business_hash=res.business_hash,
            source_digest=res.lineage.source_digest, materialized_at=now_t,
            lineage_available_time=now_t, source_component_state=bad_hash,
        )
    # 5) mismatched source_digest
    with pytest.raises(DataContractError):
        dstore.publish_revision(
            series_key=skey, target_open=t0, target_close=res.target_close,
            record=res.record, lineage_dict=lin_dict, business_hash=res.business_hash,
            source_digest="f" * 64, materialized_at=now_t,
            lineage_available_time=now_t, source_component_state=good_state,
        )
    assert dstore.query_revision_audit(series_key=skey) == []


def test_mtf_final_03_legacy_db_missing_source_state_refuses_new_revision(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    store, ing, svc = _setup(tmp_path, "f03", clock_fn=lambda: datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc))
    for i in range(4):
        ing.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            data_type="ohlcv", timeframe="1h",
            records=[_make_bar(t0 + timedelta(hours=i), "1h", h="110", rx=datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc))],
        )
    ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        records=[_make_bar(t0 + timedelta(hours=2), "1h", h="150", rx=datetime(2026, 12, 1, 6, 30, tzinfo=timezone.utc))],
    )
    svc.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.SYSTEM_CORE,
    )
    # Simulate legacy 5fe3991 DB where source_state_json is NULL
    con = sqlite3.connect(str(svc.derived_store.db_path))
    con.execute("UPDATE derived_revisions SET source_state_json = NULL")
    con.execute("UPDATE derived_lineage_events SET source_state_json = NULL")
    con.commit()
    con.close()

    for _ in range(2):
        _, _, svc2 = _setup(tmp_path, "f03", clock_fn=lambda: datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc))
        with pytest.raises(DataConflictError, match="MIGRATION_REQUIRED"):
            svc2.materialize_derived_bars(
                exchange="binance", market_type="spot", symbol="BTCUSDT",
                source_timeframe="1h", target_timeframe="4h",
                decision_time=datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc),
                actor_role=ActorRole.SYSTEM_CORE,
            )
    aud = svc2.query_derived_revision_audit(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        availability_basis="OBSERVED_LIVE", actor_role=ActorRole.SYSTEM_CORE,
    )
    assert len(aud) == 1 and Decimal(aud[0].record["high"]) == Decimal("150")


def test_mtf_final_04_same_component_version_different_content_always_rejected() -> None:
    auth = {
        "2026-12-01T00:00:00+00:00": {
            "data_version_num": 1,
            "received_time": "2026-12-01T01:00:10+00:00",
            "source_publish_time": None,
            "revision_id": "rev_a",
            "content_hash": "aaa",
        }
    }
    for cand_rx in (
        "2026-12-01T01:00:05+00:00",  # earlier
        "2026-12-01T01:00:10+00:00",  # same
        "2026-12-01T01:00:20+00:00",  # later
    ):
        cand = {
            "2026-12-01T00:00:00+00:00": {
                "data_version_num": 1,
                "received_time": cand_rx,
                "source_publish_time": None,
                "revision_id": "rev_b",
                "content_hash": "bbb",
            }
        }
        with pytest.raises(DataConflictError):
            DerivedBarStore._assert_not_regressing_source_state(cand, auth, "OBSERVED_LIVE")


def test_mtf_final_05_real_file_publish_lock_contention(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    cur_t = [datetime(2026, 12, 1, 5, 0, 0, tzinfo=timezone.utc)]
    store, ing, svc = _setup(tmp_path, "f05", clock_fn=lambda: cur_t[0])
    for i in range(4):
        ing.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            data_type="ohlcv", timeframe="1h",
            records=[_make_bar(t0 + timedelta(hours=i), "1h", rx=datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc))],
        )

    other_store = DerivedBarStore(svc.derived_root)
    lock_acquired = threading.Event()
    release_lock = threading.Event()

    def _holder():
        with other_store._publish_lock():
            lock_acquired.set()
            release_lock.wait(timeout=5)

    ht = threading.Thread(target=_holder)
    ht.start()
    assert lock_acquired.wait(timeout=5)

    res_box: list[Any] = []
    def _writer():
        res_box.extend(
            svc.materialize_derived_bars(
                exchange="binance", market_type="spot", symbol="BTCUSDT",
                source_timeframe="1h", target_timeframe="4h",
                decision_time=datetime(2026, 12, 1, 5, 0, 0, tzinfo=timezone.utc),
                actor_role=ActorRole.SYSTEM_CORE,
            )
        )

    wt = threading.Thread(target=_writer)
    wt.start()
    time.sleep(0.15)
    cur_t[0] = datetime(2026, 12, 1, 5, 0, 40, tzinfo=timezone.utc)
    release_lock.set()
    ht.join(timeout=5)
    wt.join(timeout=5)

    assert len(res_box) == 1
    assert res_box[0].record["available_time"] >= datetime(2026, 12, 1, 5, 0, 40, tzinfo=timezone.utc)
    assert svc.query_derived_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 5, 0, 20, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
    ) == []


def test_mtf_final_06_real_sqlite_write_transaction_contention(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    cur_t = [datetime(2026, 12, 1, 5, 0, 0, tzinfo=timezone.utc)]
    store, ing, svc = _setup(tmp_path, "f06", clock_fn=lambda: cur_t[0])
    for i in range(4):
        ing.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            data_type="ohlcv", timeframe="1h",
            records=[_make_bar(t0 + timedelta(hours=i), "1h", rx=datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc))],
        )

    # Connection A holds a real SQLite BEGIN IMMEDIATE write transaction
    con_a = sqlite3.connect(str(svc.derived_store.db_path), timeout=10.0)
    con_a.execute("BEGIN IMMEDIATE")

    res_box: list[Any] = []
    def _writer():
        res_box.extend(
            svc.materialize_derived_bars(
                exchange="binance", market_type="spot", symbol="BTCUSDT",
                source_timeframe="1h", target_timeframe="4h",
                decision_time=datetime(2026, 12, 1, 5, 0, 0, tzinfo=timezone.utc),
                actor_role=ActorRole.SYSTEM_CORE,
            )
        )

    wt = threading.Thread(target=_writer)
    wt.start()
    time.sleep(0.2)
    # Advance clock while Task B is blocked waiting on SQLite BEGIN IMMEDIATE
    cur_t[0] = datetime(2026, 12, 1, 5, 0, 50, tzinfo=timezone.utc)
    con_a.rollback()
    con_a.close()
    wt.join(timeout=10)

    assert len(res_box) == 1
    assert res_box[0].record["available_time"] >= datetime(2026, 12, 1, 5, 0, 50, tzinfo=timezone.utc)
    assert svc.query_derived_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 5, 0, 30, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
    ) == []
    assert len(
        svc.query_derived_point_in_time(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            source_timeframe="1h", target_timeframe="4h",
            decision_time=datetime(2026, 12, 1, 5, 0, 50, tzinfo=timezone.utc),
            actor_role=ActorRole.STRATEGIST_AGENT,
        )
    ) == 1
