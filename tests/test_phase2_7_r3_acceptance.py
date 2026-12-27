"""PHASE 2.7 R3 专项验收测试（DSV-R2-07/10/13/15/16）。"""

from __future__ import annotations

import subprocess
import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole, DataZone
from data.aggregation.engine import AggregationService
from data.collectors.base import initialize_trusted_data_store
from data.collectors.ingestion import MarketIngestionService
from data.contracts import DataConflictError, DataContractError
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


def _ingest_ohlcv(ing: MarketIngestionService, *, event_time: datetime, close: str, rx: datetime, timeframe: str = "1h", symbol: str = "BTCUSDT", market_type: str = "spot") -> None:
    step = timedelta(hours=1) if timeframe == "1h" else timedelta(hours=4)
    ing.ingest_records(
        exchange="binance", market_type=market_type, symbol=symbol, data_type="ohlcv", timeframe=timeframe,
        records=[{
            "source": "offline_fixture", "exchange": "binance", "market_type": market_type, "symbol": symbol,
            "data_type": "ohlcv", "timeframe": timeframe, "event_time": event_time, "open_time": event_time,
            "close_time": event_time + step, "available_time": event_time + step,
            "received_time": rx, "availability_basis": "OBSERVED_LIVE", "data_version": "v1", "is_final": True,
            "open": Decimal("90000"), "high": Decimal("91000"), "low": Decimal("89000"),
            "close": Decimal(close), "volume": Decimal("10"),
        }],
    )


def test_dsv_r2_10_real_subprocess_freeze_dataset_crash_recovery(tmp_path: Path) -> None:
    """DSV-R2-10: 真实子进程调用 DatasetService.freeze_dataset() 并在发布阶段 os._exit(9)，新进程无部分 FROZEN。"""
    st, ing, _, _, vs, _, _ = _make_env(tmp_path, "r3_sub_crash")
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t1 + timedelta(seconds=5), market_type="perp")

    crash_script = f"""
import os
from datetime import datetime, timedelta, timezone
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
        dataset_version_id='dsv_sub_crash', dataset_name='sc', dataset_purpose='p',
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=t1 + timedelta(minutes=5),
        data_cutoff=t1 + timedelta(minutes=5), window_start=t0, window_end=t1,
        series_specs=[DatasetSeriesSpec('binance', 'perp', 'BTCUSDT', 'ohlcv', '1h')],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity='sys',
    )
"""
    p = subprocess.run([sys.executable, "-c", crash_script], capture_output=True, text=True)
    assert p.returncode == 9, p.stderr
    reopened = DatasetVersionStore(vs.db_path).get_version("dsv_sub_crash")
    assert reopened.status == DatasetLifecycleStatus.BUILDING
    with pytest.raises(DataContractError, match="BUILDING"):
        DatasetVersionStore(vs.db_path).load_verified_manifest("dsv_sub_crash")


def test_dsv_r2_13_same_target_4h_native_report_does_not_cover_derived_4h(tmp_path: Path) -> None:
    """DSV-R2-13: 同交易所/市场/标的/目标周期 4h 下，原生 4h 质量报告不得覆盖派生 4h 质量资格。"""
    st, ing, agg, qs, vs, _, svc = _make_env(tmp_path, "r3_4h_iso")
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    for i in range(4):
        _ingest_ohlcv(ing, event_time=t0 + timedelta(hours=i), close="90100", rx=t0 + timedelta(hours=4, minutes=1))
    _ingest_ohlcv(ing, event_time=t0, close="90100", rx=t0 + timedelta(hours=4, minutes=1), timeframe="4h")
    agg.materialize_derived_bars(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=t0 + timedelta(hours=4, minutes=5),
        actor_role=ActorRole.SYSTEM_CORE,
    )
    mon = DataQualityMonitor()
    nat_4h_rep = mon.evaluate_partition_from_store(
        st, exchange="binance", market_type="spot", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="4h",
        window_start=t0, window_end=t0 + timedelta(hours=4),
        decision_time=t0 + timedelta(hours=5), actor_role=ActorRole.STRATEGIST_AGENT, quality_store=qs,
    )
    cutoff = datetime.now(timezone.utc) + timedelta(seconds=5)
    svc.freeze_dataset(
        dataset_version_id="dsv_4h_iso", dataset_name="iso", dataset_purpose="p",
        data_qualification=DataQualification.EXPLORATORY_RESEARCH, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
        window_start=t0, window_end=t0 + timedelta(hours=4),
        series_specs=[
            DatasetSeriesSpec("binance", "spot", "BTCUSDT", "ohlcv", "4h"),
            DatasetSeriesSpec("binance", "spot", "BTCUSDT", "ohlcv", "4h", origin_type=DatasetOriginType.DERIVED_AGGREGATION, source_timeframe="1h", aggregation_algorithm_version=agg.algorithm_version),
        ],
        quality_report_ids=[nat_4h_rep.report_id],
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    _, mf = vs.load_verified_manifest("dsv_4h_iso")
    assert "DERIVED_AGGREGATION|binance|spot|BTCUSDT|ohlcv|4h" in mf.unverified_series_keys


def test_dsv_r2_15_16_universe_a_vs_b_and_upper_cutoff_cap(tmp_path: Path) -> None:
    """DSV-R2-15/16: 冻结绑定 A 后发布 B 仍读 A；冻结截止 2025 时显式请求 2026 仍被上限裁剪。"""
    _, ing, _, _, _, uni, svc = _make_env(tmp_path, "r3_uni_ab")
    t_2024 = datetime(2024, 1, 1, tzinfo=timezone.utc)
    t_2025 = datetime(2025, 1, 1, tzinfo=timezone.utc)
    t_2026 = datetime(2026, 1, 1, tzinfo=timezone.utc)
    _ingest_ohlcv(ing, event_time=t_2024, close="90100", rx=t_2024 + timedelta(hours=1, seconds=5), market_type="perp")

    uni.register_version(
        asset_universe_version_id="uni_A", universe_name="u", rule_version="r1",
        entries=[
            AssetUniverseEntry("binance", "perp", "BTCUSDT", "BN:P:BTCUSDT", t_2024, None, t_2024, "LISTED", "ELIGIBLE", "ok", "fix", "r1"),
            AssetUniverseEntry("binance", "perp", "BTCUSDT", "BN:P:BTCUSDT", t_2024, None, t_2026, "LISTED", "INELIGIBLE", "retro", "fix", "r2"),
        ],
        created_at=t_2026, created_by="sys",
    )
    svc.freeze_dataset(
        dataset_version_id="dsv_u_a", dataset_name="u", dataset_purpose="p",
        data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
        query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=t_2025, data_cutoff=t_2025,
        window_start=t_2024, window_end=t_2024 + timedelta(hours=1),
        series_specs=[DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")],
        asset_universe_version_id="uni_A",
        actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
    )
    uni.register_version(
        asset_universe_version_id="uni_B", universe_name="u", rule_version="r2",
        entries=[AssetUniverseEntry("binance", "perp", "ETHUSDT", "BN:P:ETHUSDT", t_2024, None, t_2024, "LISTED", "ELIGIBLE", "new", "fix", "r2")],
        created_at=t_2026, created_by="sys",
    )
    # 即使显式传 2026 知识时间，也必须被 2025 冻结截止上限裁剪，且只读 A 不读 B
    u_res = svc.query_bound_universe_as_of(
        dataset_version_id="dsv_u_a",
        as_of_time=datetime(2024, 6, 1, tzinfo=timezone.utc),
        decision_time=t_2026,
    )
    assert [e.symbol for e in u_res] == ["BTCUSDT"]


def test_dsv_r2_07_derived_watermark_detects_concurrent_update_and_retries(tmp_path: Path) -> None:
    """DSV-R2-07: 双派生序列冻结期间若水位持续变化，有限重试后必须保守抛 DataConflictError，不生成混合快照。"""
    _, ing, agg, _, _, _, svc = _make_env(tmp_path, "r3_der_retry")
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    for sym in ("BTCUSDT", "ETHUSDT"):
        for i in range(4):
            _ingest_ohlcv(ing, event_time=t0 + timedelta(hours=i), close="90100", rx=t0 + timedelta(hours=4, minutes=1), symbol=sym)
        agg.materialize_derived_bars(
            exchange="binance", market_type="spot", symbol=sym,
            source_timeframe="1h", target_timeframe="4h",
            decision_time=t0 + timedelta(hours=4, minutes=5),
            actor_role=ActorRole.SYSTEM_CORE,
        )
    seq = iter([
        {"derived:a": (1, 1, 1, "L1")},
        {"derived:a": (2, 2, 2, "L2")},
        {"derived:a": (2, 2, 2, "L2")},
        {"derived:a": (3, 3, 3, "L3")},
        {"derived:a": (3, 3, 3, "L3")},
        {"derived:a": (4, 4, 4, "L4")},
    ])
    cutoff = datetime.now(timezone.utc) + timedelta(seconds=5)
    with patch.object(svc, "_capture_source_watermarks", side_effect=lambda *a, **k: next(seq)):
        with pytest.raises(DataConflictError, match="DSV-R1-05"):
            svc.freeze_dataset(
                dataset_version_id="dsv_der_conflict", dataset_name="dc", dataset_purpose="p",
                data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
                query_mode=PITQueryMode.OBSERVED_AS_OF, research_as_of=cutoff, data_cutoff=cutoff,
                window_start=t0, window_end=t0 + timedelta(hours=4),
                series_specs=[
                    DatasetSeriesSpec("binance", "spot", "BTCUSDT", "ohlcv", "4h", origin_type=DatasetOriginType.DERIVED_AGGREGATION, source_timeframe="1h", aggregation_algorithm_version=agg.algorithm_version),
                    DatasetSeriesSpec("binance", "spot", "ETHUSDT", "ohlcv", "4h", origin_type=DatasetOriginType.DERIVED_AGGREGATION, source_timeframe="1h", aggregation_algorithm_version=agg.algorithm_version),
                ],
                actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
            )
