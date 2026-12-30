"""PHASE 2.3 Final Acceptance Gates regression suite (FINAL-GATE-01, FINAL-GATE-02, FINAL-P1)."""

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
)
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode
from data.storage.index_store import compute_market_event_key


def _make_store(tmp_path: Path) -> tuple[DuckDBParquetStore, MarketIngestionService]:
    parquet_root = tmp_path / "parquet"
    duckdb_path = tmp_path / "market.duckdb"
    store = DuckDBParquetStore(duckdb_path=duckdb_path, parquet_root=parquet_root)
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(store, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return store, MarketIngestionService(store)


def _ohlcv_rec(open_dt: datetime, rx_dt: datetime, close_px: str) -> dict[str, Any]:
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


def _mock_kline_adapter(rows_by_open_ms: dict[int, str], http_calls: list[str] | None = None) -> BinancePublicAdapter:
    def handler(request: httpx.Request) -> httpx.Response:
        if http_calls is not None:
            http_calls.append(str(request.url))
        if request.url.path.endswith("/api/v3/time"):
            return httpx.Response(200, json={"serverTime": int(datetime(2026, 12, 10, tzinfo=timezone.utc).timestamp() * 1000)})
        start_ms = int(request.url.params.get("startTime", "0"))
        end_ms = int(request.url.params.get("endTime", "0"))
        out = []
        for oms in sorted(rows_by_open_ms):
            if start_ms <= oms <= end_ms:
                px = rows_by_open_ms[oms]
                cms = oms + 3600_000 - 1
                out.append([oms, px, px, px, px, "1.0", cms, "100.0", 5, "0.5", "50.0", "0"])
        return httpx.Response(200, json=out)

    return BinancePublicAdapter(
        transport=httpx.MockTransport(handler),
        clock_fn=lambda: datetime(2026, 12, 10, tzinfo=timezone.utc),
        sleep_fn=lambda _s: None,
    )


def test_final_gate_01_case1_and_case5_incomplete_recovery_and_idempotent_journal(tmp_path: Path) -> None:
    store, ingestion = _make_store(tmp_path)
    t1 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 12, 1, 1, 0, tzinfo=timezone.utc)
    rx1 = datetime(2026, 12, 1, 1, 0, 5, tzinfo=timezone.utc)
    rx2 = datetime(2026, 12, 1, 2, 0, 5, tzinfo=timezone.utc)

    ingestion.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h", records=[_ohlcv_rec(t1, rx1, "90000")],
    )
    ingestion.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h", records=[_ohlcv_rec(t2, rx2, "91000")],
    )
    pkey = "binance/spot/BTCUSDT/ohlcv/1h"
    batches = store.index_store.list_committed_batches(pkey)
    assert len(batches) == 2
    batch_b_file = Path(batches[1]["parquet_path"])
    backup_b = tmp_path / "batch_b.bak"
    shutil.copy2(batch_b_file, backup_b)

    # Case 5: duplicate a journal line (at-least-once delivery with identical event_id)
    jpath = store.index_store.journal_path
    lines = jpath.read_text(encoding="utf-8").splitlines()
    jpath.write_text("\n".join(lines + [lines[0]]) + "\n", encoding="utf-8")

    # Case 1: delete Batch B file, keep Batch A in SQLite
    batch_b_file.unlink()
    with pytest.raises(DataContractError, match="RECOVERY_REQUIRED"):
        store.rebuild_partition_index(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            data_type="ohlcv", timeframe="1h", mode="normal_recovery",
        )
    assert store.index_store.get_partition_state(pkey) == "RECOVERY_REQUIRED"

    # Second recovery attempt must NOT falsely mark READY just because Batch A is in SQLite
    with pytest.raises(DataContractError, match="RECOVERY_REQUIRED"):
        store.rebuild_partition_index(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            data_type="ohlcv", timeframe="1h", mode="normal_recovery",
        )
    assert store.index_store.get_partition_state(pkey) == "RECOVERY_REQUIRED"

    # Formal PIT must refuse partial Batch A
    with pytest.raises(DataContractError, match="RECOVERY_REQUIRED"):
        store.query_point_in_time(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            data_type="ohlcv", timeframe="1h",
            decision_time=datetime(2026, 12, 2, tzinfo=timezone.utc),
            actor_role=ActorRole.STRATEGIST_AGENT,
            query_mode=PITQueryMode.OBSERVED_AS_OF,
        )

    # Restore Batch B -> controlled recovery restores complete A + B (and deduplicates duplicate journal line)
    shutil.copy2(backup_b, batch_b_file)
    res = store.rebuild_partition_index(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h", mode="normal_recovery",
    )
    assert res["state"] == "READY"
    assert res["indexed_batches"] == 2
    assert res["indexed_rows"] == 2
    pit = store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        decision_time=datetime(2026, 12, 2, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
    )
    assert len(pit) == 2


def test_final_gate_01_case2_mid_rebuild_crash_stays_blocked(tmp_path: Path) -> None:
    store, ingestion = _make_store(tmp_path)
    t1 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    rx1 = datetime(2026, 12, 1, 1, 0, 5, tzinfo=timezone.utc)
    ingestion.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h", records=[_ohlcv_rec(t1, rx1, "90000")],
    )
    # Remove journal and simulate subprocess killed right after entering REBUILDING
    store.index_store.journal_path.unlink()
    script = f"""
import os
from pathlib import Path
from data.storage.index_store import PartitionIndexStore
idx = PartitionIndexStore(Path({str(store.parquet_root / '_metadata' / 'ingestion_index.db')!r}))
idx.set_partition_state("binance/spot/BTCUSDT/ohlcv/1h", "REBUILDING")
os._exit(9)
"""
    env = dict(os.environ, PYTHONPATH=os.getcwd())
    proc = subprocess.run([sys.executable, "-c", script], env=env)
    assert proc.returncode == 9

    store2, _ = _make_store(tmp_path)
    with pytest.raises(DataContractError, match="REBUILDING"):
        store2.query_point_in_time(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            data_type="ohlcv", timeframe="1h",
            decision_time=datetime(2026, 12, 2, tzinfo=timezone.utc),
            actor_role=ActorRole.STRATEGIST_AGENT,
            query_mode=PITQueryMode.OBSERVED_AS_OF,
        )
    with pytest.raises(DataContractError, match="RECOVERY_REQUIRED"):
        store2.rebuild_partition_index(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            data_type="ohlcv", timeframe="1h", mode="normal_recovery",
        )


def test_final_gate_01_case3_outbox_crash_before_journal_append(tmp_path: Path) -> None:
    parquet_root = tmp_path / "parquet"
    duckdb_path = tmp_path / "market.duckdb"
    script = f"""
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole
from data.collectors.base import initialize_trusted_data_store
from data.collectors.ingestion import MarketIngestionService
from data.storage.duckdb_store import DuckDBParquetStore

store = DuckDBParquetStore(parquet_root=Path({str(parquet_root)!r}), duckdb_path=Path({str(duckdb_path)!r}))
initialize_trusted_data_store(store, config=load_and_validate_config_dir(Path("./config")), actor_role=ActorRole.SYSTEM_CORE, freeze=True)
store.index_store.flush_journal_outbox = lambda: os._exit(9)
ing = MarketIngestionService(store)
t1 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
rx1 = datetime(2026, 12, 1, 1, 0, 5, tzinfo=timezone.utc)
ing.ingest_records(
    exchange="binance", market_type="spot", symbol="BTCUSDT",
    data_type="ohlcv", timeframe="1h",
    records=[{{
        "source": "binance_public_rest", "exchange": "binance", "market_type": "spot",
        "symbol": "BTCUSDT", "data_type": "ohlcv", "timeframe": "1h",
        "event_time": t1, "open_time": t1, "close_time": t1 + timedelta(hours=1),
        "available_time": t1 + timedelta(hours=1), "received_time": rx1,
        "source_publish_time": None, "availability_basis": "OBSERVED_LIVE",
        "latency_model_version": None, "data_version": "v1", "is_final": True,
        "open": Decimal("90000"), "high": Decimal("90010"), "low": Decimal("89990"),
        "close": Decimal("90000"), "volume": Decimal("1"), "quote_volume": Decimal("100"),
        "trade_count": 2,
    }}],
)
"""
    env = dict(os.environ, PYTHONPATH=os.getcwd())
    proc = subprocess.run([sys.executable, "-c", script], env=env)
    assert proc.returncode == 9

    store2, _ = _make_store(tmp_path)
    # Journal was never appended before crash, yet SQLite + outbox preserved both data and obs evidence
    assert not store2.index_store.journal_path.exists()
    pit = store2.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        decision_time=datetime(2026, 12, 2, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
    )
    assert len(pit) == 1
    assert store2.index_store.flush_journal_outbox() == 1
    assert len(store2.index_store.read_commit_journal("binance/spot/BTCUSDT/ohlcv/1h")) == 1


def test_final_gate_01_case4_committed_corruption_blocks_read_and_write(tmp_path: Path) -> None:
    reset_shared_rate_limiters_for_test()
    store, ingestion = _make_store(tmp_path)
    t1 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 12, 1, 1, 0, tzinfo=timezone.utc)
    rx = datetime(2026, 12, 1, 2, 0, 5, tzinfo=timezone.utc)
    ingestion.ingest_records(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h", records=[_ohlcv_rec(t1, rx, "90000")],
    )
    adapter = _mock_kline_adapter({})
    dl = HistoricalBackfillDownloader(adapter=adapter, ingestion=ingestion)

    # Unpublished orphan file alone reports RECOVERY_REQUIRED for audit but committed_corruption is False
    orphan = store.parquet_root / "binance" / "spot" / "BTCUSDT" / "ohlcv" / "1h" / "2026-12" / "part_orphan.parquet"
    orphan.write_bytes(b"orphan")
    chk_orphan = dl.verify_archive_integrity(market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h")
    assert chk_orphan["committed_corruption"] is False
    assert chk_orphan["integrity_status"] == "RECOVERY_REQUIRED"
    assert store.index_store.get_partition_state("binance/spot/BTCUSDT/ohlcv/1h") == "READY"
    orphan.unlink()

    # Corrupt actual COMMITTED file -> must lock partition to RECOVERY_REQUIRED blocking BOTH read and write
    pf = Path(store.index_store.list_committed_batches("binance/spot/BTCUSDT/ohlcv/1h")[0]["parquet_path"])
    pf.write_bytes(b"corrupted-bytes")
    chk_bad = dl.verify_archive_integrity(market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h")
    assert chk_bad["committed_corruption"] is True
    assert store.index_store.get_partition_state("binance/spot/BTCUSDT/ohlcv/1h") == "RECOVERY_REQUIRED"
    with pytest.raises(DataContractError, match="RECOVERY_REQUIRED"):
        store.query_point_in_time(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            data_type="ohlcv", timeframe="1h",
            decision_time=datetime(2026, 12, 2, tzinfo=timezone.utc),
            actor_role=ActorRole.STRATEGIST_AGENT,
            query_mode=PITQueryMode.OBSERVED_AS_OF,
        )
    with pytest.raises(DataContractError, match="RECOVERY_REQUIRED"):
        ingestion.ingest_records(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            data_type="ohlcv", timeframe="1h", records=[_ohlcv_rec(t2, rx, "91000")],
        )


def test_final_gate_02_formal_scheduler_process_exclusivity(tmp_path: Path) -> None:
    reset_shared_rate_limiters_for_test()
    lock_path = tmp_path / "parquet" / "_metadata" / "formal_backfill_scheduler.lock"
    ready_file = tmp_path / "holder_ready"
    holder_code = f"""
import time
from pathlib import Path
from data.historical.downloader import FormalSchedulerLock
with FormalSchedulerLock(Path({str(lock_path)!r})):
    Path({str(ready_file)!r}).write_text("ok", encoding="utf-8")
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

        # Second formal scheduler process with a different job must be rejected BEFORE sending any HTTP request
        http_calls: list[str] = []
        store, ingestion = _make_store(tmp_path)
        adapter = _mock_kline_adapter({}, http_calls=http_calls)
        dl = HistoricalBackfillDownloader(adapter=adapter, ingestion=ingestion)
        with pytest.raises(SchedulerAlreadyRunningError):
            run_formal_backfill_job(
                dl,
                lock_path=lock_path,
                market_type="spot",
                symbol="BTCUSDT",
                data_type="ohlcv",
                timeframe="1h",
                start_time=datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc),
                end_time=datetime(2026, 12, 1, 2, 0, tzinfo=timezone.utc),
            )
        assert http_calls == []
    finally:
        holder.kill()
        holder.wait(timeout=5)

    # After abnormal termination (SIGKILL), OS releases flock so next formal run acquires it cleanly
    store, ingestion = _make_store(tmp_path)
    adapter = _mock_kline_adapter({})
    dl = HistoricalBackfillDownloader(adapter=adapter, ingestion=ingestion)
    res = run_formal_backfill_job(
        dl,
        lock_path=lock_path,
        market_type="spot",
        symbol="BTCUSDT",
        data_type="ohlcv",
        timeframe="1h",
        start_time=datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc),
        end_time=datetime(2026, 12, 1, 2, 0, tzinfo=timezone.utc),
    )
    assert res["status"] == "COMPLETED"


def test_final_p1_persisted_stats_after_crash_recovery_and_legacy_unknown(tmp_path: Path) -> None:
    reset_shared_rate_limiters_for_test()
    parquet_root = tmp_path / "parquet"
    duckdb_path = tmp_path / "market.duckdb"
    cp_db = parquet_root / "_metadata" / "backfill_jobs.db"
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t3 = datetime(2026, 12, 1, 3, 0, tzinfo=timezone.utc)

    # Subprocess commits 3 rows and exits before checkpoint update (rows_written stays 0 in DB)
    crash_script = f"""
import os
from datetime import datetime, timezone
from pathlib import Path
import httpx
from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole
from data.collectors.base import initialize_trusted_data_store
from data.collectors.binance import BinancePublicAdapter
from data.collectors.ingestion import MarketIngestionService
from data.historical.downloader import BackfillCheckpointStore, HistoricalBackfillDownloader
from data.storage.duckdb_store import DuckDBParquetStore

store = DuckDBParquetStore(parquet_root=Path({str(parquet_root)!r}), duckdb_path=Path({str(duckdb_path)!r}))
initialize_trusted_data_store(store, config=load_and_validate_config_dir(Path("./config")), actor_role=ActorRole.SYSTEM_CORE, freeze=True)
ing = MarketIngestionService(store)
cp = BackfillCheckpointStore(Path({str(cp_db)!r}))
t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
rows = {{int((t0.timestamp() + i * 3600) * 1000): str(90000 + i) for i in range(3)}}

def handler(request):
    if request.url.path.endswith("/api/v3/time"):
        return httpx.Response(200, json={{"serverTime": int(datetime(2026, 12, 10, tzinfo=timezone.utc).timestamp() * 1000)}})
    s = int(request.url.params["startTime"])
    e = int(request.url.params["endTime"])
    out = [[k, v, v, v, v, "1.0", k + 3599999, "100.0", 5, "0.5", "50.0", "0"] for k, v in sorted(rows.items()) if s <= k <= e]
    return httpx.Response(200, json=out)

adapter = BinancePublicAdapter(
    transport=httpx.MockTransport(handler),
    clock_fn=lambda: datetime(2026, 12, 10, tzinfo=timezone.utc),
    sleep_fn=lambda _s: None,
)
orig_update = cp.update_checkpoint
def crash_after_first(job_id, **kw):
    if kw.get("pages_fetched", 0) >= 1:
        os._exit(9)
    return orig_update(job_id, **kw)
cp.update_checkpoint = crash_after_first
dl = HistoricalBackfillDownloader(adapter=adapter, ingestion=ing, checkpoint_store=cp)
jid = cp.create_job(
    exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
    start_time=t0, end_time=datetime(2026, 12, 1, 3, 0, tzinfo=timezone.utc),
    pre_existing_events=0,
)
Path({str(tmp_path / 'jid.txt')!r}).write_text(jid, encoding="utf-8")
dl.resume_job(jid)
"""
    env = dict(os.environ, PYTHONPATH=os.getcwd())
    proc = subprocess.run([sys.executable, "-c", crash_script], env=env)
    assert proc.returncode == 9
    jid = (tmp_path / "jid.txt").read_text(encoding="utf-8").strip()

    # Fresh process recovery
    store, ingestion = _make_store(tmp_path)
    cp = BackfillCheckpointStore(cp_db)
    rows_ms = {int((t0.timestamp() + i * 3600) * 1000): str(90000 + i) for i in range(3)}
    adapter = _mock_kline_adapter(rows_ms)
    dl = HistoricalBackfillDownloader(adapter=adapter, ingestion=ingestion, checkpoint_store=cp)
    res_imm = dl.resume_job(jid)
    res_get = cp.get_job(jid)
    cp_reopen = BackfillCheckpointStore(cp_db)
    res_reopen = cp_reopen.get_job(jid)
    res_repeat = dl.resume_job(jid)

    for snap in (res_imm, res_get, res_reopen, res_repeat):
        assert snap is not None
        assert snap["status"] == "COMPLETED"
        assert snap["cursor_time"] == t3
        assert snap["rows_written"] == 0
        assert snap["attempt_inserted_rows"] == 0
        assert snap["duplicate_hit_rows"] == 3
        assert snap["job_committed_rows"] == 3
        assert snap["archive_unique_events"] == 3
        assert snap["logical_committed_rows"] == 3

    # Verify archive physical rows & revision/observation identities
    integrity = dl.verify_archive_integrity(market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h")
    assert integrity["total_indexed_rows"] == 3
    assert integrity["integrity_ok"] is True
    mk0 = compute_market_event_key(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h", event_time=t0,
    )
    assert len(store.index_store.load_versions_for_events([mk0])[mk0]) == 1

    # Legacy job without pre_existing_events must explicitly return "UNKNOWN"
    legacy_jid = cp.create_job(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        start_time=t0, end_time=t3, pre_existing_events=None,
    )
    leg_res = dl.resume_job(legacy_jid)
    assert leg_res["job_committed_rows"] == "UNKNOWN"
    assert leg_res["archive_unique_events"] == 3
