"""PHASE 2.7 R5 — 唯一剩余生产 P0-B（真实质量评估输入摘要与冻结输入身份一致）前置失败回归。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole, DataZone
from data.collectors.base import initialize_trusted_data_store
from data.collectors.ingestion import MarketIngestionService
from data.contracts import DataContractError
from data.datasets import (
    DataQualification,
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
    qs = DataQualityStore(tmp_path / f"dq_{name}.sqlite")
    vs = DatasetVersionStore(tmp_path / f"dsv_{name}.sqlite")
    svc = DatasetService(version_store=vs, market_store=st, quality_store=qs)
    return st, ing, qs, vs, svc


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


def test_r5_p0_b_missing_slot_backfill_same_revision_count_rejected(tmp_path: Path) -> None:
    """窗口 06:00-08:00，Q1 仅评估 07:00-08:00 (1槽/缺1槽/rev=0)；随后补录 06:00-07:00 (rx=07:00:05)。

    冻结截止仍为 08:05，冻结输入含 2 槽且 revision_count 仍为 0，旧 Q1 不得成为完整可信质量证明。
    """
    st, ing, qs, _, svc = _make_env(tmp_path, "r5_backfill_slot")
    t06 = datetime(2026, 12, 1, 6, 0, tzinfo=timezone.utc)
    t07 = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t08 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    cutoff = datetime(2026, 12, 1, 8, 5, tzinfo=timezone.utc)

    _ingest_ohlcv(ing, event_time=t07, close="90100", rx=datetime(2026, 12, 1, 8, 0, 5, tzinfo=timezone.utc))
    mon = DataQualityMonitor()
    q1 = mon.evaluate_partition_from_store(
        st, exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        window_start=t06, window_end=t08, decision_time=cutoff,
        actor_role=ActorRole.STRATEGIST_AGENT, quality_store=qs,
    )
    assert q1.observed_slots == 1 and q1.missing_slots == 1 and q1.revision_count == 0

    # 补录缺失的 06:00-07:00 v1，合法历史接收时间 07:00:05（早于 cutoff=08:05）
    _ingest_ohlcv(ing, event_time=t06, close="90050", rx=datetime(2026, 12, 1, 7, 0, 5, tzinfo=timezone.utc))
    spec = DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")
    with pytest.raises(DataContractError):
        svc.freeze_dataset(
            dataset_version_id="dsv_r5_stale_q1", dataset_name="sq", dataset_purpose="p",
            data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
            query_mode=PITQueryMode.OBSERVED_AS_OF,
            research_as_of=cutoff, data_cutoff=cutoff,
            window_start=t06, window_end=t08,
            series_specs=[spec], quality_report_ids=[q1.report_id],
            actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
        )


def test_r5_p0_b_earlier_observation_same_revision_count_rejected(tmp_path: Path) -> None:
    """同一事件 07:00 v1 首次 rx=08:00:20 时生成 Q1 (rev=0)；随后补录更早 rx=08:00:02 (rev 仍为 0)。

    冻结截止 08:05 包含两条不同观察证据，旧 Q1 输入身份不同，不得自动代表完整质量覆盖。
    """
    st, ing, qs, _, svc = _make_env(tmp_path, "r5_obs_diff")
    t07 = datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc)
    t08 = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    cutoff = datetime(2026, 12, 1, 8, 5, tzinfo=timezone.utc)

    _ingest_ohlcv(ing, event_time=t07, close="90100", rx=datetime(2026, 12, 1, 8, 0, 20, tzinfo=timezone.utc))
    mon = DataQualityMonitor()
    q1 = mon.evaluate_partition_from_store(
        st, exchange="binance", market_type="perp", symbol="BTCUSDT",
        data_type="ohlcv", timeframe="1h",
        window_start=t07, window_end=t08, decision_time=cutoff,
        actor_role=ActorRole.STRATEGIST_AGENT, quality_store=qs,
    )
    assert q1.revision_count == 0

    _ingest_ohlcv(ing, event_time=t07, close="90100", rx=datetime(2026, 12, 1, 8, 0, 2, tzinfo=timezone.utc))
    spec = DatasetSeriesSpec("binance", "perp", "BTCUSDT", "ohlcv", "1h")
    with pytest.raises(DataContractError):
        svc.freeze_dataset(
            dataset_version_id="dsv_r5_obs_q1", dataset_name="oq", dataset_purpose="p",
            data_qualification=DataQualification.VERIFIED_PIT, data_zone=DataZone.HISTORICAL_RESEARCH,
            query_mode=PITQueryMode.OBSERVED_AS_OF,
            research_as_of=cutoff, data_cutoff=cutoff,
            window_start=t07, window_end=t08,
            series_specs=[spec], quality_report_ids=[q1.report_id],
            actor_role=ActorRole.SYSTEM_CORE, actor_identity="sys",
        )
