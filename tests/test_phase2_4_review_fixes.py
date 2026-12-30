"""PHASE 2.4 First Independent Source Review regression matrix (MTF-R1-01 ~ MTF-R1-20)."""

from __future__ import annotations

import os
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
from data.aggregation import (
    AggregationService,
    InvalidTimeframeError,
    OHLCVAggregator,
    TimeframeSpec,
    reconcile_native_vs_derived,
)
from data.collectors.base import initialize_trusted_data_store
from data.collectors.ingestion import MarketIngestionService
from data.contracts import DataContractError, TIMEFRAME_SECONDS, validate_market_row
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
    symbol: str = "BTCUSDT",
    market_type: str = "spot",
    data_version: str = "v1",
) -> dict[str, Any]:
    close_dt = open_dt + timedelta(seconds=TIMEFRAME_SECONDS[tf])
    return validate_market_row(
        "ohlcv",
        {
            "source": "offline_fixture",
            "exchange": "binance",
            "market_type": market_type,
            "symbol": symbol,
            "data_type": "ohlcv",
            "timeframe": tf,
            "event_time": open_dt,
            "open_time": open_dt,
            "close_time": close_dt,
            "available_time": avail or close_dt,
            "received_time": rx or (close_dt + timedelta(seconds=5)),
            "source_publish_time": pub,
            "availability_basis": basis,
            "latency_model_version": "conservative_v1" if basis == "ESTIMATED_CONSERVATIVE_MODEL" else None,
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


def _setup(tmp_path: Path, name: str = "r1", *, clock_fn=None):
    store = DuckDBParquetStore(
        duckdb_path=tmp_path / f"{name}.duckdb",
        parquet_root=tmp_path / f"pq_{name}",
    )
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(store, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing = MarketIngestionService(store)
    svc = AggregationService(store, clock_fn=clock_fn)
    return store, ing, svc


def test_mtf_r1_01_02_actual_completion_clock_and_target_pit(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    # 4 bars all received by 04:30, formal aggregation completes at 05:10
    now_clock = [datetime(2026, 12, 1, 5, 10, tzinfo=timezone.utc)]
    store, ing, svc = _setup(tmp_path, "r1_01", clock_fn=lambda: now_clock[0])
    for i in range(4):
        rx = datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc) if i == 3 else (t0 + timedelta(hours=i + 1, seconds=5))
        ing.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            data_type="ohlcv", timeframe="1h", records=[_make_bar(t0 + timedelta(hours=i), "1h", rx=rx)],
        )

    # MTF-R1-02: No explicit aggregation_time passed -> uses trusted actual completion clock (05:10), NOT 04:30
    mat = svc.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 5, 10, tzinfo=timezone.utc),
        actor_role=ActorRole.SYSTEM_CORE,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
    )
    assert len(mat) == 1 and mat[0].status == "COMPLETE"
    assert mat[0].record["available_time"] == datetime(2026, 12, 1, 5, 10, tzinfo=timezone.utc)
    assert mat[0].record["received_time"] == datetime(2026, 12, 1, 5, 10, tzinfo=timezone.utc)

    # MTF-R1-01: At 05:00 formal derived bar MUST NOT be visible; at 05:10 exact boundary it IS visible
    early = svc.query_derived_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
    )
    assert early == []

    on_time = svc.query_derived_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 5, 10, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
    )
    assert len(on_time) == 1
    assert on_time[0].record["data_version"] == "v1"


def test_mtf_r1_03_04_05_query_side_effect_free_and_aba_replay(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    clk = [datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc)]
    store, ing, svc = _setup(tmp_path, "r1_03", clock_fn=lambda: clk[0])

    # Materialize v1 (high=110) visible at 04:30
    for i in range(4):
        rx = datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc) if i == 3 else (t0 + timedelta(hours=i + 1, seconds=5))
        ing.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            data_type="ohlcv", timeframe="1h", records=[_make_bar(t0 + timedelta(hours=i), "1h", h="110", rx=rx)],
        )
    svc.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc),
        actor_role=ActorRole.SYSTEM_CORE,
    )

    # Source revision B at 06:30 -> high=150 -> materialize v2
    ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        records=[_make_bar(t0 + timedelta(hours=2), "1h", h="150", rx=datetime(2026, 12, 1, 6, 30, tzinfo=timezone.utc))],
    )
    clk[0] = datetime(2026, 12, 1, 6, 35, tzinfo=timezone.utc)
    svc.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 6, 35, tzinfo=timezone.utc),
        actor_role=ActorRole.SYSTEM_CORE,
    )

    # MTF-R1-03: 05:00 -> 07:00 -> 05:30 -> 08:00 query sequence does not create extra revisions
    # MTF-R1-04: future-first 07:00 -> 05:00 -> 08:00 -> 05:30 produces identical results
    for seq in (
        [(5, 0, "110", "v1"), (7, 0, "150", "v2"), (5, 30, "110", "v1"), (8, 0, "150", "v2")],
        [(7, 0, "150", "v2"), (5, 0, "110", "v1"), (8, 0, "150", "v2"), (5, 30, "110", "v1")],
    ):
        for hh, mm, exp_h, exp_v in seq:
            rows = svc.query_derived_point_in_time(
                exchange="binance", market_type="spot", symbol="BTCUSDT",
                source_timeframe="1h", target_timeframe="4h",
                decision_time=datetime(2026, 12, 1, hh, mm, tzinfo=timezone.utc),
                actor_role=ActorRole.STRATEGIST_AGENT,
            )
            assert len(rows) == 1
            assert Decimal(rows[0].record["high"]) == Decimal(exp_h)
            assert rows[0].record["data_version"] == exp_v

    # Read-only compute_as_of has zero side effects
    comp = svc.compute_as_of(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
    )
    assert Decimal(comp[0].record["high"]) == Decimal("110")

    audit = svc.query_derived_revision_audit(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        availability_basis="OBSERVED_LIVE",
        actor_role=ActorRole.SYSTEM_CORE,
    )
    assert [a.record["data_version"] for a in audit] == ["v1", "v2"]

    # MTF-R1-05: True A -> B -> A2 revision creates v3; replaying initial A materialize must NOT create v4
    ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        records=[_make_bar(t0 + timedelta(hours=2), "1h", h="110", rx=datetime(2026, 12, 1, 8, 30, tzinfo=timezone.utc))],
    )
    clk[0] = datetime(2026, 12, 1, 8, 35, tzinfo=timezone.utc)
    svc.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 8, 35, tzinfo=timezone.utc),
        actor_role=ActorRole.SYSTEM_CORE,
    )
    # Replay exact initial A (04:30)
    svc.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc),
        actor_role=ActorRole.SYSTEM_CORE,
    )
    audit2 = svc.query_derived_revision_audit(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        availability_basis="OBSERVED_LIVE",
        actor_role=ActorRole.SYSTEM_CORE,
    )
    assert [a.record["data_version"] for a in audit2] == ["v1", "v2", "v3"]


def test_mtf_r1_06_07_08_09_persistence_restart_atomicity_and_concurrency(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    clk = [datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc)]
    store, ing, svc = _setup(tmp_path, "r1_06", clock_fn=lambda: clk[0])

    # MTF-R1-06: Native 4h and derived 4h coexist independently
    ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="4h",
        records=[_make_bar(t0, "4h", h="120", rx=datetime(2026, 12, 1, 4, 5, tzinfo=timezone.utc))],
    )
    for i in range(4):
        ing.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            data_type="ohlcv", timeframe="1h",
            records=[_make_bar(t0 + timedelta(hours=i), "1h", h="110", rx=t0 + timedelta(hours=i + 1, seconds=5))],
        )
    svc.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.SYSTEM_CORE,
    )

    native = store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="4h",
        decision_time=datetime(2026, 12, 1, 6, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
    )
    assert Decimal(native[0]["high"]) == Decimal("120")

    # MTF-R1-07: Fresh Python subprocess restarts and reads persisted derived version, lineage, hash & PIT
    script = f"""
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole
from data.aggregation import AggregationService
from data.collectors.base import initialize_trusted_data_store
from data.storage.duckdb_store import DuckDBParquetStore

st = DuckDBParquetStore(Path({str(store.duckdb_path)!r}), Path({str(store.parquet_root)!r}))
initialize_trusted_data_store(st, config=load_and_validate_config_dir(Path("./config")), actor_role=ActorRole.SYSTEM_CORE, freeze=True)
svc2 = AggregationService(st)
rows = svc2.query_derived_point_in_time(
    exchange="binance", market_type="spot", symbol="BTCUSDT",
    source_timeframe="1h", target_timeframe="4h",
    decision_time=datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc),
    actor_role=ActorRole.STRATEGIST_AGENT,
)
assert len(rows) == 1
assert rows[0].record["data_version"] == "v1"
assert Decimal(rows[0].record["high"]) == Decimal("110")
assert rows[0].lineage is not None and rows[0].lineage.source_event_count == 4
"""
    proc = subprocess.run([sys.executable, "-c", script], env=dict(os.environ, PYTHONPATH=os.getcwd()), capture_output=True, text=True)
    assert proc.returncode == 0, proc.stderr

    # MTF-R1-08: Publish crash mid-transaction leaves zero partial revision visible
    ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        records=[_make_bar(t0 + timedelta(hours=2), "1h", h="160", rx=datetime(2026, 12, 1, 6, 0, tzinfo=timezone.utc))],
    )
    orig_publish = svc.derived_store._insert_lineage_in_tx

    def _boom(*args, **kwargs):
        raise RuntimeError("injected publish failure")

    svc.derived_store._insert_lineage_in_tx = _boom  # type: ignore[assignment]
    try:
        clk[0] = datetime(2026, 12, 1, 6, 5, tzinfo=timezone.utc)
        with pytest.raises(RuntimeError, match="injected publish failure"):
            svc.materialize_derived_bars(
                exchange="binance", market_type="spot", symbol="BTCUSDT",
                source_timeframe="1h", target_timeframe="4h",
                decision_time=datetime(2026, 12, 1, 6, 5, tzinfo=timezone.utc),
                actor_role=ActorRole.SYSTEM_CORE,
            )
    finally:
        svc.derived_store._insert_lineage_in_tx = orig_publish  # type: ignore[assignment]

    audit_after_fail = svc.query_derived_revision_audit(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        availability_basis="OBSERVED_LIVE",
        actor_role=ActorRole.SYSTEM_CORE,
    )
    assert [a.record["data_version"] for a in audit_after_fail] == ["v1"]

    # MTF-R1-09: Concurrent materialization of same derived event yields single v2 (no duplicate revisions)
    errs: list[Exception] = []

    def _worker():
        try:
            svc.materialize_derived_bars(
                exchange="binance", market_type="spot", symbol="BTCUSDT",
                source_timeframe="1h", target_timeframe="4h",
                decision_time=datetime(2026, 12, 1, 6, 5, tzinfo=timezone.utc),
                actor_role=ActorRole.SYSTEM_CORE,
            )
        except Exception as exc:  # pragma: no cover
            errs.append(exc)

    t_a = threading.Thread(target=_worker)
    t_b = threading.Thread(target=_worker)
    t_a.start(); t_b.start(); t_a.join(); t_b.join()
    assert errs == []
    audit_conc = svc.query_derived_revision_audit(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        availability_basis="OBSERVED_LIVE",
        actor_role=ActorRole.SYSTEM_CORE,
    )
    assert [a.record["data_version"] for a in audit_conc] == ["v1", "v2"]


def test_mtf_r1_10_to_20_remaining_gates(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    clk = [datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc)]
    store, ing, svc = _setup(tmp_path, "r1_rest", clock_fn=lambda: clk[0])

    for i in range(4):
        ing.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            data_type="ohlcv", timeframe="1h",
            records=[_make_bar(t0 + timedelta(hours=i), "1h", h="110", rx=datetime(2026, 12, 1, 4, 10, tzinfo=timezone.utc))],
        )
    # Materialize bucket 00:00-04:00 (visible 04:30)
    svc.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc),
        actor_role=ActorRole.SYSTEM_CORE,
    )

    # MTF-R1-10 & MTF-R1-11: research_as_of / data_cutoff individually restrict target visibility
    assert svc.query_derived_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 6, 0, tzinfo=timezone.utc),
        research_as_of=datetime(2026, 12, 1, 4, 20, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
    ) == []
    assert svc.query_derived_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 6, 0, tzinfo=timezone.utc),
        data_cutoff=datetime(2026, 12, 1, 4, 20, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
    ) == []

    # MTF-R1-12: MARKET_AS_OF target not visible before max(source_publish_time)
    st_m, ing_m, svc_m = _setup(tmp_path, "r1_mkt", clock_fn=lambda: datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc))
    for i in range(4):
        pub_t = datetime(2026, 12, 1, 5, 20, tzinfo=timezone.utc) if i == 3 else (t0 + timedelta(hours=i + 1, seconds=2))
        ing_m.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            data_type="ohlcv", timeframe="1h",
            records=[_make_bar(t0 + timedelta(hours=i), "1h", basis="EXCHANGE_HISTORY_RECONSTRUCTED", pub=pub_t, rx=datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc))],
        )
    svc_m.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 6, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.SYSTEM_CORE,
        query_mode=PITQueryMode.MARKET_AS_OF,
    )
    assert svc_m.query_derived_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
        query_mode=PITQueryMode.MARKET_AS_OF,
    ) == []
    assert len(svc_m.query_derived_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 5, 20, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
        query_mode=PITQueryMode.MARKET_AS_OF,
    )) == 1

    # MTF-R1-13: ESTIMATED & UNVERIFIED rejected from strict aggregation
    agg = OHLCVAggregator(TimeframeSpec("1h", "4h"))
    for bad_basis in ("ESTIMATED_CONSERVATIVE_MODEL", "UNVERIFIED_FINAL_ONLY"):
        bad_bars = [_make_bar(t0 + timedelta(hours=i), "1h", basis=bad_basis) for i in range(4)]
        with pytest.raises(DataContractError, match="MTF-17"):
            agg.aggregate_bucket(target_open=t0, components=bad_bars, data_zone=DataZone.LIVE_OBSERVATION)

    # MTF-R1-14: Explicit [00:00, 12:00) with middle 04:00-08:00 completely missing -> COMPLETE, INCOMPLETE, COMPLETE
    for i in range(8, 12):
        ing.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            data_type="ohlcv", timeframe="1h",
            records=[_make_bar(t0 + timedelta(hours=i), "1h", rx=datetime(2026, 12, 1, 12, 5, tzinfo=timezone.utc))],
        )
    range_res = svc.compute_as_of(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 13, 0, tzinfo=timezone.utc),
        start_time=t0,
        end_time=t0 + timedelta(hours=12),
        actor_role=ActorRole.STRATEGIST_AGENT,
    )
    assert [r.status for r in range_res] == ["COMPLETE", "INCOMPLETE", "COMPLETE"]

    # MTF-R1-15: Half-open end_time=04:00 never emits [04:00, 08:00) bucket
    ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        records=[_make_bar(t0 + timedelta(hours=4), "1h", rx=datetime(2026, 12, 1, 5, 5, tzinfo=timezone.utc))],
    )
    ho_res = svc.compute_as_of(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 6, 0, tzinfo=timezone.utc),
        start_time=t0,
        end_time=t0 + timedelta(hours=4),
        actor_role=ActorRole.STRATEGIST_AGENT,
    )
    assert len(ho_res) == 1 and ho_res[0].target_open == t0

    # MTF-R1-16: Lineage-only revision at 07:30 keeps v2 and is NOT visible at 07:00
    ing.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        records=[_make_bar(t0 + timedelta(hours=2), "1h", h="110", c="103", rx=datetime(2026, 12, 1, 7, 30, tzinfo=timezone.utc))],
    )
    clk[0] = datetime(2026, 12, 1, 7, 30, tzinfo=timezone.utc)
    svc.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 7, 30, tzinfo=timezone.utc),
        actor_role=ActorRole.SYSTEM_CORE,
    )
    at_0700 = svc.query_derived_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
    )
    at_0800 = svc.query_derived_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
    )
    assert at_0700[0].record["data_version"] == "v1"
    assert at_0800[0].record["data_version"] == "v1"
    assert at_0700[0].lineage.source_digest != at_0800[0].lineage.source_digest

    # MTF-R1-17: Caller mutation of record & nested lineage parameters cannot mutate persisted state
    at_0800[0].record["close"] = "999999"
    at_0800[0].lineage.aggregation_parameters["tampered"] = True
    fresh = svc.query_derived_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
    )
    assert Decimal(fresh[0].record["close"]) == Decimal("102")
    assert "tampered" not in fresh[0].lineage.aggregation_parameters

    # MTF-R1-18: Forged identical content_hash with differing business values rejected
    b_dup_a = _make_bar(t0, "1h", c="102")
    b_dup_b = _make_bar(t0, "1h", c="109")
    b_dup_b["content_hash"] = b_dup_a["content_hash"]
    with pytest.raises(DataContractError, match="不一致|冲突"):
        agg.aggregate_bucket(target_open=t0, components=[b_dup_a, b_dup_b], data_zone=DataZone.LIVE_OBSERVATION)

    # MTF-R1-19: Reconciliation rejects empty, symbol/market mismatch, and duplicate multi-revision ambiguity
    empty_rec = reconcile_native_vs_derived([], [])
    assert empty_rec["status"] == "NO_DATA" and empty_rec["is_reconciled"] is False
    n_btc = _make_bar(t0, "4h", symbol="BTCUSDT")
    d_eth = _make_bar(t0, "4h", symbol="ETHUSDT")
    with pytest.raises(DataContractError):
        reconcile_native_vs_derived([n_btc], [d_eth])
    with pytest.raises(DataContractError):
        reconcile_native_vs_derived([n_btc, _make_bar(t0, "4h", symbol="BTCUSDT", c="109", data_version="v2")], [n_btc])

    # MTF-R1-20: Unregistered resource & ordinary research role denied full revision audit
    with pytest.raises(SecurityViolationError):
        svc.query_derived_revision_audit(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            source_timeframe="1h", target_timeframe="4h",
            availability_basis="OBSERVED_LIVE",
            actor_role=ActorRole.STRATEGIST_AGENT,
        )
    with pytest.raises(SecurityViolationError):
        svc.query_derived_point_in_time(
            exchange="binance", market_type="spot", symbol="DOGEUSDT",
            source_timeframe="1h", target_timeframe="4h",
            decision_time=datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc),
            actor_role=ActorRole.STRATEGIST_AGENT,
        )
