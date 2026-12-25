"""PHASE 2.3 FINAL CLOSURE regression suite (CLOSE-01-A, CLOSE-01-B, CLOSE-02-A, CLOSE-02-B)."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole
from data.collectors.base import initialize_trusted_data_store
from data.collectors.binance import BinancePublicAdapter
from data.collectors.ingestion import MarketIngestionService
from data.collectors.rate_limiter import reset_shared_rate_limiters_for_test
from data.contracts import DataContractError
from data.historical.downloader import (
    BackfillCheckpointStore,
    HistoricalBackfillDownloader,
    SchedulerAlreadyRunningError,
    run_formal_backfill_job,
    trusted_scheduler_lock_path,
)
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode


def _make_store(tmp_path: Path) -> tuple[DuckDBParquetStore, MarketIngestionService]:
    store = DuckDBParquetStore(
        duckdb_path=tmp_path / "market.duckdb",
        parquet_root=tmp_path / "parquet",
    )
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(store, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return store, MarketIngestionService(store)


def _ohlcv(open_dt: datetime, rx_dt: datetime, close_px: str) -> dict[str, Any]:
    close_dt = open_dt + timedelta(hours=1)
    return {
        "source": "binance_public_rest",
        "exchange": "binance",
        "market_type": "spot",
        "symbol": "BTCUSDT",
        "data_type": "ohlcv",
        "timeframe": "1h",
        "event_time": open_dt,
        "open_time": open_dt,
        "close_time": close_dt,
        "available_time": close_dt,
        "received_time": rx_dt,
        "source_publish_time": None,
        "availability_basis": "OBSERVED_LIVE",
        "latency_model_version": None,
        "data_version": "v1",
        "is_final": True,
        "open": Decimal(close_px),
        "high": Decimal(close_px) + Decimal("10"),
        "low": Decimal(close_px) - Decimal("10"),
        "close": Decimal(close_px),
        "volume": Decimal("1.5"),
        "quote_volume": Decimal("1500"),
        "trade_count": 10,
    }


def _mock_adapter(http_calls: list[str] | None = None) -> BinancePublicAdapter:
    def handler(request: httpx.Request) -> httpx.Response:
        if http_calls is not None:
            http_calls.append(str(request.url))
        if request.url.path.endswith("/api/v3/time"):
            return httpx.Response(200, json={"serverTime": int(datetime(2026, 12, 10, tzinfo=timezone.utc).timestamp() * 1000)})
        return httpx.Response(200, json=[])

    return BinancePublicAdapter(
        transport=httpx.MockTransport(handler),
        clock_fn=lambda: datetime(2026, 12, 10, tzinfo=timezone.utc),
        sleep_fn=lambda _s: None,
    )


def test_close_01_a_repeated_recovery_without_journal_stays_locked(tmp_path: Path) -> None:
    pkey = "binance/spot/BTCUSDT/ohlcv/1h"
    store, ingestion = _make_store(tmp_path)
    t1 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 12, 1, 1, 0, tzinfo=timezone.utc)
    rx1 = datetime(2026, 12, 1, 1, 0, 5, tzinfo=timezone.utc)
    rx2 = datetime(2026, 12, 1, 2, 0, 5, tzinfo=timezone.utc)

    ingestion.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h", records=[_ohlcv(t1, rx1, "90000")],
    )
    store.index_store.journal_path.unlink()
    store.index_store.set_partition_state(pkey, "REBUILDING", last_error="REBUILD_INCOMPLETE: simulated crash")

    for attempt in range(1, 5):
        cur_store, cur_ing = _make_store(tmp_path) if attempt == 4 else (store, ingestion)
        with pytest.raises(DataContractError, match="RECOVERY_REQUIRED"):
            cur_store.rebuild_partition_index(
                exchange="binance", market_type="spot", symbol="BTCUSDT",
                data_type="ohlcv", timeframe="1h", mode="normal_recovery",
            )
        assert cur_store.index_store.get_partition_state(pkey) == "RECOVERY_REQUIRED"
        err = cur_store.index_store.get_partition_last_error(pkey) or ""
        assert err.startswith("REBUILD_INCOMPLETE:")
        with pytest.raises(DataContractError, match="RECOVERY_REQUIRED"):
            cur_store.query_point_in_time(
                exchange="binance", market_type="spot", symbol="BTCUSDT",
                data_type="ohlcv", timeframe="1h",
                decision_time=datetime(2026, 12, 2, tzinfo=timezone.utc),
                actor_role=ActorRole.STRATEGIST_AGENT,
                query_mode=PITQueryMode.OBSERVED_AS_OF,
            )
        with pytest.raises(DataContractError, match="RECOVERY_REQUIRED"):
            cur_ing.ingest_records(
                exchange="binance", market_type="spot", symbol="BTCUSDT",
                data_type="ohlcv", timeframe="1h", records=[_ohlcv(t2, rx2, "91000")],
            )


def test_close_01_b_subprocess_crash_between_batch_a_and_b_during_real_rebuild(tmp_path: Path) -> None:
    pkey = "binance/spot/BTCUSDT/ohlcv/1h"
    store, ingestion = _make_store(tmp_path)
    t1 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 12, 1, 1, 0, tzinfo=timezone.utc)
    rx1 = datetime(2026, 12, 1, 1, 0, 5, tzinfo=timezone.utc)
    rx2 = datetime(2026, 12, 1, 2, 0, 5, tzinfo=timezone.utc)

    ingestion.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h", records=[_ohlcv(t1, rx1, "90000")],
    )
    ingestion.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h", records=[_ohlcv(t2, rx2, "91000")],
    )
    journal_path = store.index_store.journal_path
    journal_backup = tmp_path / "commit_journal.bak"
    shutil.copy2(journal_path, journal_backup)

    # Simulate lost index DB (keep parquet files + journal)
    (store.parquet_root / "_metadata" / "ingestion_index.db").unlink()

    crash_script = f"""
import os
from pathlib import Path
from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole
from data.collectors.base import initialize_trusted_data_store
from data.storage.duckdb_store import DuckDBParquetStore

store = DuckDBParquetStore(
    duckdb_path=Path({str(tmp_path / 'market.duckdb')!r}),
    parquet_root=Path({str(tmp_path / 'parquet')!r}),
)
initialize_trusted_data_store(store, config=load_and_validate_config_dir(Path("./config")), actor_role=ActorRole.SYSTEM_CORE, freeze=True)
orig_commit = store.index_store.commit_logical_batch
calls = [0]
def crash_after_batch_a(*args, **kwargs):
    res = orig_commit(*args, **kwargs)
    calls[0] += 1
    if calls[0] == 1:
        os._exit(9)
    return res
store.index_store.commit_logical_batch = crash_after_batch_a
store.rebuild_partition_index(
    exchange="binance", market_type="spot", symbol="BTCUSDT",
    data_type="ohlcv", timeframe="1h", mode="normal_recovery",
)
"""
    env = dict(os.environ, PYTHONPATH=os.getcwd())
    proc = subprocess.run([sys.executable, "-c", crash_script], env=env)
    assert proc.returncode == 9

    # Simulate journal subsequently unavailable while Batch A is already committed in partial SQLite index
    journal_path.unlink()
    store2, _ = _make_store(tmp_path)
    assert store2.index_store.has_committed_batches(pkey) is True

    for _ in range(2):
        with pytest.raises(DataContractError, match="RECOVERY_REQUIRED"):
            store2.rebuild_partition_index(
                exchange="binance", market_type="spot", symbol="BTCUSDT",
                data_type="ohlcv", timeframe="1h", mode="normal_recovery",
            )
        assert store2.index_store.get_partition_state(pkey) == "RECOVERY_REQUIRED"
        with pytest.raises(DataContractError, match="RECOVERY_REQUIRED"):
            store2.query_point_in_time(
                exchange="binance", market_type="spot", symbol="BTCUSDT",
                data_type="ohlcv", timeframe="1h",
                decision_time=datetime(2026, 12, 2, tzinfo=timezone.utc),
                actor_role=ActorRole.STRATEGIST_AGENT,
                query_mode=PITQueryMode.OBSERVED_AS_OF,
            )

    # Restore trusted journal -> controlled recovery completes A + B
    shutil.copy2(journal_backup, journal_path)
    res = store2.rebuild_partition_index(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h", mode="normal_recovery",
    )
    assert res["state"] == "READY"
    assert res["indexed_batches"] == 2
    assert res["indexed_rows"] == 2


def test_close_02_a_and_b_non_bypassable_scheduler_lock(tmp_path: Path) -> None:
    reset_shared_rate_limiters_for_test()
    store, ingestion = _make_store(tmp_path)
    lock_path = trusted_scheduler_lock_path(store)
    ready_file = tmp_path / "holder_ready"
    holder_code = f"""
import os, time
from pathlib import Path
from data.historical.downloader import FormalSchedulerLock
with FormalSchedulerLock(Path({str(lock_path)!r})):
    Path({str(ready_file)!r}).write_text(str(os.getpid()), encoding="utf-8")
    time.sleep(5)
"""
    env = dict(os.environ, PYTHONPATH=os.getcwd())
    holder = subprocess.Popen([sys.executable, "-c", holder_code], env=env)
    try:
        for _ in range(50):
            if ready_file.exists():
                break
            time.sleep(0.05)
        assert ready_file.exists()
        holder_pid = ready_file.read_text(encoding="utf-8").strip()
        assert f"pid={holder_pid}" in lock_path.read_text(encoding="utf-8")

        http_calls: list[str] = []
        dl = HistoricalBackfillDownloader(adapter=_mock_adapter(http_calls), ingestion=ingestion)
        t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
        t2 = datetime(2026, 12, 1, 2, 0, tzinfo=timezone.utc)

        # CLOSE-02-A: Direct run_backfill() and resume_job() must both be rejected before any HTTP request
        with pytest.raises(SchedulerAlreadyRunningError):
            dl.run_backfill(
                market_type="spot", symbol="BTCUSDT", data_type="ohlcv",
                timeframe="1h", start_time=t0, end_time=t2,
            )
        jid = dl.checkpoint_store.create_job(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            data_type="ohlcv", timeframe="1h", start_time=t0, end_time=t2,
        )
        with pytest.raises(SchedulerAlreadyRunningError):
            dl.resume_job(jid)
        assert http_calls == []

        # CLOSE-02-B: Overriding lock_path must be rejected before any HTTP request
        with pytest.raises(SchedulerAlreadyRunningError, match="禁止覆盖"):
            run_formal_backfill_job(
                dl,
                lock_path=tmp_path / "alternate.lock",
                market_type="spot", symbol="BTCUSDT", data_type="ohlcv",
                timeframe="1h", start_time=t0, end_time=t2,
            )
        assert http_calls == []
    finally:
        holder.kill()
        holder.wait(timeout=5)

    # After holder process dies abnormally (SIGKILL), fresh run succeeds cleanly
    dl_after = HistoricalBackfillDownloader(adapter=_mock_adapter(), ingestion=ingestion)
    res = run_formal_backfill_job(
        dl_after,
        market_type="spot", symbol="BTCUSDT", data_type="ohlcv",
        timeframe="1h",
        start_time=datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc),
        end_time=datetime(2026, 12, 1, 2, 0, tzinfo=timezone.utc),
    )
    assert res["status"] == "COMPLETED"
