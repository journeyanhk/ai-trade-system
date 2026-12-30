"""PHASE 2.7 R4 专项正式集成证据测试（双进程崩溃恢复、MARKET_AS_OF 质量绑定、双解释器全模块复现）。"""

from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
import threading
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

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


def _ingest_ohlcv(ing: MarketIngestionService, *, event_time: datetime, close: str, rx: datetime, timeframe: str = "1h", market_type: str = "perp", basis: str = "OBSERVED_LIVE", source_publish_time: datetime | None = None) -> None:
    step = timedelta(hours=1) if timeframe == "1h" else timedelta(hours=4)
    rec = {
        "source": "offline_fixture", "exchange": "binance", "market_type": market_type, "symbol": "BTCUSDT",
        "data_type": "ohlcv", "timeframe": timeframe, "event_time": event_time, "open_time": event_time,
        "close_time": event_time + step, "available_time": event_time + step,
        "received_time": rx, "availability_basis": basis, "data_version": "v1", "is_final": True,
        "open": Decimal("90000"), "high": Decimal("91000"), "low": Decimal("89000"),
        "close": Decimal(close), "volume": Decimal("10"),
    }
    if source_publish_time is not None:
        rec["source_publish_time"] = source_publish_time
    ing.ingest_records(exchange="binance", market_type=market_type, symbol="BTCUSDT", data_type="ohlcv", timeframe=timeframe, records=[rec])


def test_r4_acc_01_two_process_crash_and_independent_recovery(tmp_path: Path) -> None:
    """DSV-R2-10: 进程 A 执行 freeze_dataset() 并在发布事务写入前 os._exit(9)；全新进程 B 验证仅见 BUILDING 且拒绝查询。"""
    st, ing, _, _, vs, _, _ = _make_env(tmp_path, "r4_2proc_crash")
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t1 + timedelta(seconds=5))

    proc_a = f"""
import os
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch
from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole, DataZone
from data.collectors.base import initialize_trusted_data_store
from data.datasets import DataQualification, DatasetSeriesSpec, DatasetService, DatasetVersionStore
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode

st = DuckDBParquetStore(Path({str(st.duckdb_path)!r}), Path({str(st.parquet_root)!r}))
cfg = load_and_validate_config_dir(Path('./config'))
initialize_trusted_data_store(st, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
vs = DatasetVersionStore(Path({str(vs.db_path)!r}))
svc = DatasetService(version_store=vs, market_store=st)
t0 = datetime.fromisoformat({t0.isoformat()!r})
t1 = datetime.fromisoformat({t1.isoformat()!r})
with patch.object(vs, 'commit_frozen_manifest', side_effect=lambda **kw: os._exit(9)):
    svc.freeze_dataset(
        dataset_version_id='dsv_2proc', dataset_name='sc', dataset_purpose='p',
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=t1 + timedelta(minutes=5),
        data_cutoff=t1 + timedelta(minutes=5), window_start=t0, window_end=t1,
        series_specs=[DatasetSeriesSpec('binance', 'perp', 'BTCUSDT', 'ohlcv', '1h')],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity='sys',
    )
"""
    pa = subprocess.run([sys.executable, "-c", proc_a], capture_output=True, text=True)
    assert pa.returncode == 9, pa.stderr

    proc_b = f"""
import json, sqlite3
from datetime import datetime, timedelta
from pathlib import Path
from core.security import ActorRole
from data.contracts import DataContractError
from data.datasets import DatasetLifecycleStatus, DatasetService, DatasetVersionStore
from data.storage.duckdb_store import DuckDBParquetStore

vs = DatasetVersionStore(Path({str(vs.db_path)!r}))
st = DuckDBParquetStore(Path({str(st.duckdb_path)!r}), Path({str(st.parquet_root)!r}))
svc = DatasetService(version_store=vs, market_store=st)
rec = vs.get_version('dsv_2proc')
con = sqlite3.connect(str(vs.db_path))
mf_cnt = con.execute("SELECT COUNT(*) FROM dataset_manifests WHERE dataset_version_id = 'dsv_2proc'").fetchone()[0]
con.close()
blocked = False
try:
    svc.query_dataset_as_of(
        dataset_version_id='dsv_2proc',
        decision_time=datetime.fromisoformat({(t1 + timedelta(minutes=5)).isoformat()!r}),
        actor_role=ActorRole.STRATEGIST_AGENT, actor_identity='s',
    )
except DataContractError:
    blocked = True
print(json.dumps({{'status': rec.status.value, 'mf_cnt': mf_cnt, 'blocked': blocked}}))
"""
    pb = subprocess.run([sys.executable, "-c", proc_b], capture_output=True, text=True, check=True)
    res_b = json.loads(pb.stdout.strip())
    assert res_b == {"status": "BUILDING", "mf_cnt": 0, "blocked": True}


def test_r4_acc_02_market_as_of_quality_and_freeze_allows_late_local_received_time(tmp_path: Path) -> None:
    """R4 P0-B: MARKET_AS_OF 历史记录 source_publish_time=08:00:10、本地 received_time=08:30:00，正式质量与冻结均应按 source_publish_time 通过。"""
    st, ing, _, qs, vs, _, svc = _make_env(tmp_path, "r4_market_as_of")
    t0 = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)
    t_pub = t_close + timedelta(seconds=10)
    t_rx_late = t_close + timedelta(minutes=30)
    _ingest_ohlcv(
        ing, event_time=t0, close="90100", rx=t_rx_late,
        basis="EXCHANGE_HISTORY_RECONSTRUCTED", source_publish_time=t_pub,
    )
    mon = DataQualityMonitor()
    rep_mkt = mon.evaluate_partition_from_store(
        st, exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        window_start=t0, window_end=t_close,
        decision_time=t_close + timedelta(minutes=5),
        query_mode=PITQueryMode.MARKET_AS_OF,
        actor_role=ActorRole.STRATEGIST_AGENT, quality_store=qs,
    )
    rec = svc.freeze_dataset(
        dataset_version_id="dsv_mkt_ok", dataset_name="mkt", dataset_purpose="p",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.MARKET_AS_OF,
        research_as_of=t_close + timedelta(minutes=5),
        data_cutoff=t_close + timedelta(minutes=5),
        window_start=t0, window_end=t_close,
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        quality_report_ids=[rep_mkt.report_id],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    assert rec.status == DatasetLifecycleStatus.FROZEN
    _, mf = vs.load_verified_manifest("dsv_mkt_ok")
    assert len(mf.quality_bindings) == 1
    assert mf.quality_bindings[0].input_evidence_digest is not None


def test_r4_acc_03_two_independent_services_concurrent_native_freeze(tmp_path: Path) -> None:
    """DSV-R2-06/09: 两个独立服务实例通过 Event 同步并发写入截止内新修订并冻结，最终状态一致且通过完整性校验。"""
    st, ing, _, _, vs, _, svc1 = _make_env(tmp_path, "r4_conc_ind")
    t0 = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t_close + timedelta(seconds=5))

    st2 = DuckDBParquetStore(st.duckdb_path, st.parquet_root)
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(st2, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    ing2 = MarketIngestionService(st2)

    ev = threading.Event()
    errs: list[Exception] = []

    def writer() -> None:
        ev.wait(timeout=5)
        try:
            _ingest_ohlcv(ing2, event_time=t0, close="90200", rx=t_close + timedelta(seconds=15))
        except Exception as exc:
            errs.append(exc)

    th = threading.Thread(target=writer)
    th.start()
    ev.set()
    rec = svc1.freeze_dataset(
        dataset_version_id="dsv_conc_2svc", dataset_name="c", dataset_purpose="p",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
        research_as_of=t_close + timedelta(minutes=1),
        data_cutoff=t_close + timedelta(minutes=1),
        window_start=t0, window_end=t_close,
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    th.join(timeout=10)
    assert not errs and rec.status == DatasetLifecycleStatus.FROZEN
    _, mf = vs.load_verified_manifest("dsv_conc_2svc")
    assert mf.manifest_digest == rec.manifest_digest
