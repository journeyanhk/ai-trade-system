"""PHASE 2.4 SECOND INDEPENDENT SOURCE REVIEW 专项回归矩阵 (MTF-R2-01 ~ MTF-R2-12)。"""

from __future__ import annotations

import os
import sqlite3
import subprocess
import sys
import threading
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole, DataZone, SecurityViolationError
from data.aggregation import AggregationService, OHLCVAggregator, TimeframeSpec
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


def _setup(tmp_path: Path, name: str, *, clock_fn=None, allow_sealed_for_tests: bool = False):
    store = DuckDBParquetStore(
        duckdb_path=tmp_path / f"{name}.duckdb",
        parquet_root=tmp_path / f"pq_{name}",
        allow_sealed_holdout_raw_for_tests=allow_sealed_for_tests,
    )
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(store, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return store, MarketIngestionService(store), AggregationService(store, clock_fn=clock_fn)


def _ingest_4h_bars(ing: MarketIngestionService, t0: datetime, *, h2: str = "110", c2: str = "102", rx_all: datetime, basis: str = "OBSERVED_LIVE", pub_map: dict[int, datetime] | None = None, avail_map: dict[int, datetime] | None = None) -> None:
    for i in range(4):
        pub_i = pub_map[i] if pub_map else None
        av_i = avail_map[i] if avail_map else (t0 + timedelta(hours=i + 1))
        ing.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            data_type="ohlcv", timeframe="1h",
            records=[_make_bar(t0 + timedelta(hours=i), "1h", h=h2 if i == 2 else "110", c=c2 if i == 2 else "102", rx=rx_all, avail=av_i, pub=pub_i, basis=basis)],
        )


def test_mtf_r2_01_dynamic_clock_completion_time(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    ticks = iter([
        datetime(2026, 12, 1, 5, 0, 0, tzinfo=timezone.utc),   # aggregation_started_at
        datetime(2026, 12, 1, 5, 0, 12, tzinfo=timezone.utc),  # aggregation_completed_at
        datetime(2026, 12, 1, 5, 0, 15, tzinfo=timezone.utc),  # published_at
    ])
    store, ing, svc = _setup(tmp_path, "r2_01", clock_fn=lambda: next(ticks))
    _ingest_4h_bars(ing, t0, rx_all=datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc))

    mat = svc.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 5, 0, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.SYSTEM_CORE,
    )
    assert mat[0].record["available_time"] >= datetime(2026, 12, 1, 5, 0, 12, tzinfo=timezone.utc)
    assert mat[0].record["received_time"] >= datetime(2026, 12, 1, 5, 0, 12, tzinfo=timezone.utc)
    assert svc.query_derived_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 5, 0, 5, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
    ) == []


def test_mtf_r2_02_lock_wait_does_not_backdate_availability(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    cur_t = [datetime(2026, 12, 1, 5, 0, 0, tzinfo=timezone.utc)]
    store, ing, svc = _setup(tmp_path, "r2_02", clock_fn=lambda: cur_t[0])
    _ingest_4h_bars(ing, t0, rx_all=datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc))

    orig_publish = svc.derived_store.publish_revision

    def _delayed_publish(*args, **kwargs):
        cur_t[0] = datetime(2026, 12, 1, 5, 0, 30, tzinfo=timezone.utc)
        return orig_publish(*args, **kwargs)

    svc.derived_store.publish_revision = _delayed_publish  # type: ignore[assignment]
    mat = svc.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 5, 0, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.SYSTEM_CORE,
    )
    assert mat[0].record["available_time"] >= datetime(2026, 12, 1, 5, 0, 30, tzinfo=timezone.utc)
    assert svc.query_derived_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 5, 0, 10, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
    ) == []


def test_mtf_r2_03_out_of_order_materialize_cannot_regress_state(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    cur_t = [datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)]
    store, ing, svc = _setup(tmp_path, "r2_03", clock_fn=lambda: cur_t[0])
    # A (04:30, high=110), B (06:30, high=150)
    _ingest_4h_bars(ing, t0, h2="110", rx_all=datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc))
    ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        records=[_make_bar(t0 + timedelta(hours=2), "1h", h="150", rx=datetime(2026, 12, 1, 6, 30, tzinfo=timezone.utc))],
    )

    # First materialize newer B (high=150) at 07:00
    svc.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.SYSTEM_CORE,
    )
    # Second: attempt to materialize unmaterialized older A (high=110) at 08:00 -> MUST be rejected!
    cur_t[0] = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    with pytest.raises(DataConflictError):
        svc.materialize_derived_bars(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            source_timeframe="1h", target_timeframe="4h",
            decision_time=datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc),
            actor_role=ActorRole.SYSTEM_CORE,
        )
    # Third: re-materialize B at 09:00 -> authoritative remains 150
    cur_t[0] = datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)
    svc.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.SYSTEM_CORE,
    )
    pit = svc.query_derived_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
    )
    assert Decimal(pit[0].record["high"]) == Decimal("150")


def test_mtf_r2_04_concurrent_stale_task_cannot_overwrite_newer_state(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    cur_t = [datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)]
    store, ing, svc = _setup(tmp_path, "r2_04", clock_fn=lambda: cur_t[0])
    _ingest_4h_bars(ing, t0, h2="110", rx_all=datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc))
    ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        records=[_make_bar(t0 + timedelta(hours=2), "1h", h="150", rx=datetime(2026, 12, 1, 6, 30, tzinfo=timezone.utc))],
    )

    old_computed = threading.Event()
    new_published = threading.Event()
    orig_compute = svc.compute_as_of

    def _sync_compute(*args, **kwargs):
        res = orig_compute(*args, **kwargs)
        if kwargs.get("decision_time") == datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc):
            old_computed.set()
            new_published.wait(timeout=5)
        return res

    svc.compute_as_of = _sync_compute  # type: ignore[assignment]
    outcomes: dict[str, Any] = {}

    def _run_old():
        try:
            svc.materialize_derived_bars(
                exchange="binance", market_type="spot", symbol="BTCUSDT",
                source_timeframe="1h", target_timeframe="4h",
                decision_time=datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc),
                actor_role=ActorRole.SYSTEM_CORE,
            )
            outcomes["old"] = "OK"
        except Exception as exc:
            outcomes["old"] = type(exc).__name__

    def _run_new():
        old_computed.wait(timeout=5)
        svc.materialize_derived_bars(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            source_timeframe="1h", target_timeframe="4h",
            decision_time=datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc),
            actor_role=ActorRole.SYSTEM_CORE,
        )
        outcomes["new"] = "OK"
        new_published.set()

    ta = threading.Thread(target=_run_old)
    tb = threading.Thread(target=_run_new)
    ta.start(); tb.start(); ta.join(); tb.join()
    assert outcomes["new"] == "OK"
    assert outcomes["old"] == "DataConflictError"
    pit = svc.query_derived_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
    )
    assert Decimal(pit[0].record["high"]) == Decimal("150")


def test_mtf_r2_05_aba_replay_and_fresh_subprocess_restart(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    cur_t = [datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc)]
    store, ing, svc = _setup(tmp_path, "r2_05", clock_fn=lambda: cur_t[0])
    _ingest_4h_bars(ing, t0, h2="110", rx_all=datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc))
    svc.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc),
        actor_role=ActorRole.SYSTEM_CORE,
    )
    ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        records=[_make_bar(t0 + timedelta(hours=2), "1h", h="150", rx=datetime(2026, 12, 1, 6, 30, tzinfo=timezone.utc))],
    )
    cur_t[0] = datetime(2026, 12, 1, 6, 35, tzinfo=timezone.utc)
    svc.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 6, 35, tzinfo=timezone.utc),
        actor_role=ActorRole.SYSTEM_CORE,
    )
    ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        records=[_make_bar(t0 + timedelta(hours=2), "1h", h="110", rx=datetime(2026, 12, 1, 8, 30, tzinfo=timezone.utc))],
    )
    cur_t[0] = datetime(2026, 12, 1, 8, 35, tzinfo=timezone.utc)
    svc.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 8, 35, tzinfo=timezone.utc),
        actor_role=ActorRole.SYSTEM_CORE,
    )
    # Replay exact A1
    svc.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc),
        actor_role=ActorRole.SYSTEM_CORE,
    )
    # Reverse query order
    for hh, exp_v in ((9, "v3"), (5, "v1"), (7, "v2")):
        rows = svc.query_derived_point_in_time(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            source_timeframe="1h", target_timeframe="4h",
            decision_time=datetime(2026, 12, 1, hh, 0, tzinfo=timezone.utc),
            actor_role=ActorRole.STRATEGIST_AGENT,
        )
        assert rows[0].record["data_version"] == exp_v

    pre_audit = svc.query_derived_revision_audit(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        availability_basis="OBSERVED_LIVE", actor_role=ActorRole.SYSTEM_CORE,
    )
    expected_snaps = [
        (
            a.record["data_version"],
            a.business_hash,
            a.lineage.source_digest,
            list(a.lineage.source_revision_ids),
            list(a.lineage.source_content_hashes),
            str(a.record["high"]),
        )
        for a in pre_audit
    ]
    script = f"""
from pathlib import Path
from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole
from data.aggregation import AggregationService
from data.collectors.base import initialize_trusted_data_store
from data.storage.duckdb_store import DuckDBParquetStore
st = DuckDBParquetStore(Path({str(store.duckdb_path)!r}), Path({str(store.parquet_root)!r}))
initialize_trusted_data_store(st, config=load_and_validate_config_dir(Path("./config")), actor_role=ActorRole.SYSTEM_CORE, freeze=True)
svc2 = AggregationService(st)
aud = svc2.query_derived_revision_audit(
    exchange="binance", market_type="spot", symbol="BTCUSDT",
    source_timeframe="1h", target_timeframe="4h",
    availability_basis="OBSERVED_LIVE", actor_role=ActorRole.SYSTEM_CORE,
)
actual = [
    (
        a.record["data_version"],
        a.business_hash,
        a.lineage.source_digest,
        list(a.lineage.source_revision_ids),
        list(a.lineage.source_content_hashes),
        str(a.record["high"]),
    )
    for a in aud
]
assert actual == {expected_snaps!r}
"""
    proc = subprocess.run([sys.executable, "-c", script], env=dict(os.environ, PYTHONPATH=os.getcwd()), capture_output=True, text=True)
    assert proc.returncode == 0, proc.stderr


def test_mtf_r2_06_publish_permission_separated_from_research_read(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    store, ing, svc = _setup(tmp_path, "r2_06", clock_fn=lambda: datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc))
    _ingest_4h_bars(ing, t0, rx_all=datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc))

    for role in (ActorRole.STRATEGIST_AGENT, ActorRole.HUNTER_AGENT, ActorRole.ANALYST_AGENT, ActorRole.VERIFIER_AGENT):
        with pytest.raises(SecurityViolationError):
            svc.materialize_derived_bars(
                exchange="binance", market_type="spot", symbol="BTCUSDT",
                source_timeframe="1h", target_timeframe="4h",
                decision_time=datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc),
                actor_role=role,
            )
        with pytest.raises(SecurityViolationError):
            svc.aggregate_point_in_time(
                exchange="binance", market_type="spot", symbol="BTCUSDT",
                source_timeframe="1h", target_timeframe="4h",
                decision_time=datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc),
                actor_role=role,
                record_derived=True,
            )
    assert svc.query_derived_revision_audit(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        availability_basis="OBSERVED_LIVE", actor_role=ActorRole.SYSTEM_CORE,
    ) == []
    assert svc.query_derived_lineage_audit(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        availability_basis="OBSERVED_LIVE", actor_role=ActorRole.SYSTEM_CORE,
    ) == []
    # SYSTEM_CORE still succeeds
    res = svc.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.SYSTEM_CORE,
    )
    assert len(res) == 1 and res[0].status == "COMPLETE"


def test_mtf_r2_07_market_as_of_lineage_visibility_boundary(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    store, ing, svc = _setup(tmp_path, "r2_07", clock_fn=lambda: datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc))
    pubs = {i: t0 + timedelta(hours=i + 1, seconds=5) for i in range(4)}
    pubs[3] = datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc)
    _ingest_4h_bars(ing, t0, c2="102", rx_all=datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc), basis="EXCHANGE_HISTORY_RECONSTRUCTED", pub_map=pubs)
    svc.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.SYSTEM_CORE,
        query_mode=PITQueryMode.MARKET_AS_OF,
    )
    # New revision on middle bar (does NOT change 4h OHLCV): pub=07:30, avail=08:00
    ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        records=[_make_bar(
            t0 + timedelta(hours=2), "1h", c="103",
            basis="EXCHANGE_HISTORY_RECONSTRUCTED",
            pub=datetime(2026, 12, 1, 7, 30, tzinfo=timezone.utc),
            avail=datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc),
            rx=datetime(2026, 12, 1, 9, 30, tzinfo=timezone.utc),
        )],
    )
    svc.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.SYSTEM_CORE,
        query_mode=PITQueryMode.MARKET_AS_OF,
    )
    at_0745 = svc.query_derived_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 7, 45, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
        query_mode=PITQueryMode.MARKET_AS_OF,
    )
    at_0800 = svc.query_derived_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
        query_mode=PITQueryMode.MARKET_AS_OF,
    )
    assert at_0745[0].record["data_version"] == "v1"
    assert at_0800[0].record["data_version"] == "v1"
    assert at_0745[0].lineage.source_digest != at_0800[0].lineage.source_digest


def test_mtf_r2_08_no_future_lineage_fallback(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    store, ing, svc = _setup(tmp_path, "r2_08", clock_fn=lambda: datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc))
    _ingest_4h_bars(ing, t0, rx_all=datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc))
    svc.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.SYSTEM_CORE,
    )
    # Push all lineage_available_time into the future (2026-12-05)
    con = sqlite3.connect(str(svc.derived_store.db_path))
    con.execute("UPDATE derived_lineage_events SET lineage_available_time = '2026-12-05T00:00:00+00:00'")
    con.commit()
    con.close()

    with pytest.raises(DataContractError, match="血缘"):
        svc.query_derived_point_in_time(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            source_timeframe="1h", target_timeframe="4h",
            decision_time=datetime(2026, 12, 1, 6, 0, tzinfo=timezone.utc),
            actor_role=ActorRole.STRATEGIST_AGENT,
        )


def test_mtf_r2_09_source_contract_and_forged_identity_rejected() -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    agg = OHLCVAggregator(TimeframeSpec("1h", "4h"))
    base = [_make_bar(t0 + timedelta(hours=i), "1h") for i in range(4)]

    # Negative volume
    bad_vol = [dict(r) for r in base]
    bad_vol[1]["volume"] = Decimal("-0.5")
    with pytest.raises(DataContractError):
        agg.aggregate_bucket(target_open=t0, components=bad_vol, data_zone=DataZone.LIVE_OBSERVATION)

    # Illegal OHLC
    bad_ohlc = [dict(r) for r in base]
    bad_ohlc[2]["high"] = Decimal("50")
    with pytest.raises(DataContractError):
        agg.aggregate_bucket(target_open=t0, components=bad_ohlc, data_zone=DataZone.LIVE_OBSERVATION)

    # Illegal data_version_num
    bad_ver = [dict(r) for r in base]
    bad_ver[0]["data_version_num"] = 999
    with pytest.raises(DataContractError):
        agg.aggregate_bucket(target_open=t0, components=bad_ver, data_zone=DataZone.LIVE_OBSERVATION)

    # Forged content_hash
    bad_hash = [dict(r) for r in base]
    bad_hash[0]["content_hash"] = "0" * 64
    with pytest.raises(DataContractError):
        agg.aggregate_bucket(target_open=t0, components=bad_hash, data_zone=DataZone.LIVE_OBSERVATION)

    # Forged revision_id
    bad_rev = [dict(r) for r in base]
    bad_rev[0]["revision_id"] = "forged-rev-id"
    with pytest.raises(DataContractError):
        agg.aggregate_bucket(target_open=t0, components=bad_rev, data_zone=DataZone.LIVE_OBSERVATION)

    # Wrong data_type
    bad_dt = [dict(r) for r in base]
    bad_dt[0]["data_type"] = "funding_rate"
    with pytest.raises(DataContractError):
        agg.aggregate_bucket(target_open=t0, components=bad_dt, data_zone=DataZone.LIVE_OBSERVATION)


def test_mtf_r2_10_strict_query_mode_allowlist(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    store, ing, svc = _setup(tmp_path, "r2_10", clock_fn=lambda: datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc))
    for bad_mode in (None, "INVALID_MODE", "UNKNOWN"):
        with pytest.raises(DataContractError):
            svc.query_derived_point_in_time(
                exchange="binance", market_type="spot", symbol="BTCUSDT",
                source_timeframe="1h", target_timeframe="4h",
                decision_time=datetime(2026, 12, 1, 6, 0, tzinfo=timezone.utc),
                actor_role=ActorRole.STRATEGIST_AGENT,
                query_mode=bad_mode,  # type: ignore[arg-type]
            )
    assert svc.query_derived_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 6, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
    ) == []
    assert svc.query_derived_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 6, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
        query_mode=PITQueryMode.MARKET_AS_OF,
    ) == []


def test_mtf_r2_11_full_lineage_audit_three_events_for_single_v1(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    cur_t = [datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc)]
    store, ing, svc = _setup(tmp_path, "r2_11", clock_fn=lambda: cur_t[0])
    _ingest_4h_bars(ing, t0, c2="102", rx_all=datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc))
    svc.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.SYSTEM_CORE,
    )
    for idx, (hh, c_val) in enumerate(((6, "103"), (7, "104")), start=1):
        rx_t = datetime(2026, 12, 1, hh, 0, tzinfo=timezone.utc)
        ing.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            data_type="ohlcv", timeframe="1h",
            records=[_make_bar(t0 + timedelta(hours=2), "1h", c=c_val, rx=rx_t)],
        )
        cur_t[0] = rx_t + timedelta(minutes=5)
        svc.materialize_derived_bars(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            source_timeframe="1h", target_timeframe="4h",
            decision_time=cur_t[0],
            actor_role=ActorRole.SYSTEM_CORE,
        )

    rev_audit = svc.query_derived_revision_audit(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        availability_basis="OBSERVED_LIVE", actor_role=ActorRole.SYSTEM_CORE,
    )
    assert [r.record["data_version"] for r in rev_audit] == ["v1"]

    lin_audit = svc.query_derived_lineage_audit(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        availability_basis="OBSERVED_LIVE", actor_role=ActorRole.SYSTEM_CORE,
    )
    assert len(lin_audit) == 3
    assert len({e["lineage_version_id"] for e in lin_audit}) == 3
    assert all(e["source_digest"] and e["source_revision_ids"] and e["aggregation_run_id"] for e in lin_audit)

    with pytest.raises(SecurityViolationError):
        svc.query_derived_lineage_audit(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            source_timeframe="1h", target_timeframe="4h",
            availability_basis="OBSERVED_LIVE", actor_role=ActorRole.STRATEGIST_AGENT,
        )


def test_mtf_r2_12_sealed_and_unregistered_derived_access_denied(tmp_path: Path) -> None:
    store = DuckDBParquetStore(tmp_path / "r2_12.duckdb", tmp_path / "pq_r2_12")
    store.register_resource_zone(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h", zone=DataZone.SEALED_HOLDOUT,
        actor_role=ActorRole.SYSTEM_CORE,
    )
    store.freeze_resource_registry()
    svc = AggregationService(store)
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)

    with pytest.raises(SecurityViolationError):
        svc.query_derived_point_in_time(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            source_timeframe="1h", target_timeframe="4h",
            decision_time=t0 + timedelta(hours=5),
            actor_role=ActorRole.STRATEGIST_AGENT,
        )
    with pytest.raises(SecurityViolationError):
        svc.materialize_derived_bars(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            source_timeframe="1h", target_timeframe="4h",
            decision_time=t0 + timedelta(hours=5),
            actor_role=ActorRole.SYSTEM_CORE,
        )
    with pytest.raises(SecurityViolationError):
        svc.materialize_derived_bars(
            exchange="binance", market_type="spot", symbol="DOGEUSDT",
            source_timeframe="1h", target_timeframe="4h",
            decision_time=t0 + timedelta(hours=5),
            actor_role=ActorRole.SYSTEM_CORE,
        )
