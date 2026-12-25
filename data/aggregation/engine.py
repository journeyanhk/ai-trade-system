"""PHASE 2.4 确定性多周期 OHLCV 聚合、严格 PIT 可见性、来源血缘与原生/派生隔离。"""

from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

from core.security import ActorRole, DataAccessScope, DataZone, PermissionGuard, SecurityViolationError
from core.types import quantize_money, quantize_price, quantize_qty, to_decimal
from data.contracts import (
    AvailabilityBasis,
    DataContractError,
    TIMEFRAME_SECONDS,
    compute_business_hash,
    validate_market_row,
)
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode

AGGREGATION_ALGORITHM_VERSION = "1.0.0"
SERIES_EXCHANGE_NATIVE = "EXCHANGE_NATIVE"
SERIES_DERIVED_AGGREGATION = "DERIVED_AGGREGATION"
SUPPORTED_AGG_TIMEFRAMES = ("1m", "5m", "15m", "1h", "4h", "1d")
_STRICT_PIT_BASES = {
    AvailabilityBasis.OBSERVED_LIVE.value,
    AvailabilityBasis.EXCHANGE_HISTORY_RECONSTRUCTED.value,
}


class InvalidTimeframeError(DataContractError):
    """不支持的周期、向下拆分或无法整除的周期组合。"""


class MissingComponentError(DataContractError):
    """缺失必要组成 K 线或时间槽不完整，禁止静默填补。"""


def _ensure_utc(dt: datetime, field_name: str) -> datetime:
    if not isinstance(dt, datetime) or dt.tzinfo is None or dt.utcoffset() is None:
        raise DataContractError(f"时间字段 {field_name!r} 必须为带时区 UTC datetime")
    return dt.astimezone(timezone.utc)


def _floor_to_timeframe(dt: datetime, tf_seconds: int) -> datetime:
    utc = _ensure_utc(dt, "event_time")
    ts = int(utc.timestamp())
    return datetime.fromtimestamp(ts - (ts % tf_seconds), tz=timezone.utc)


@dataclass(frozen=True)
class TimeframeSpec:
    """确定性周期转换规格（强制严格大于来源周期且整除，UTC [open_time, close_time)）。"""

    source_timeframe: str
    target_timeframe: str

    def __post_init__(self) -> None:
        if self.source_timeframe not in SUPPORTED_AGG_TIMEFRAMES:
            raise InvalidTimeframeError(f"不支持的来源周期: {self.source_timeframe!r}")
        if self.target_timeframe not in SUPPORTED_AGG_TIMEFRAMES:
            raise InvalidTimeframeError(f"不支持的目标周期: {self.target_timeframe!r}")
        src_s = TIMEFRAME_SECONDS[self.source_timeframe]
        tgt_s = TIMEFRAME_SECONDS[self.target_timeframe]
        if tgt_s <= src_s:
            raise InvalidTimeframeError(
                f"禁止向下或同周期聚合: {self.source_timeframe} -> {self.target_timeframe}"
            )
        if tgt_s % src_s != 0:
            raise InvalidTimeframeError(
                f"目标周期 {self.target_timeframe} ({tgt_s}s) 不能被来源周期 {self.source_timeframe} ({src_s}s) 整除"
            )

    @property
    def source_seconds(self) -> int:
        return TIMEFRAME_SECONDS[self.source_timeframe]

    @property
    def target_seconds(self) -> int:
        return TIMEFRAME_SECONDS[self.target_timeframe]

    @property
    def expected_component_count(self) -> int:
        return self.target_seconds // self.source_seconds

    def target_bucket_for(self, dt: datetime) -> tuple[datetime, datetime]:
        open_dt = _floor_to_timeframe(dt, self.target_seconds)
        return open_dt, open_dt + timedelta(seconds=self.target_seconds)

    def expected_slots(self, target_open: datetime) -> list[datetime]:
        o = _ensure_utc(target_open, "target_open")
        if int(o.timestamp()) % self.target_seconds != 0 or o.microsecond != 0:
            raise InvalidTimeframeError(
                f"目标 K 线 open_time ({o.isoformat()}) 未对齐周期 {self.target_timeframe} UTC 边界"
            )
        step = timedelta(seconds=self.source_seconds)
        return [o + step * i for i in range(self.expected_component_count)]


@dataclass(frozen=True)
class AggregationLineage:
    """不可变聚合来源血缘记录。"""

    source_timeframe: str
    target_timeframe: str
    source_event_count: int
    expected_component_count: int
    source_revision_ids: tuple[str, ...]
    source_content_hashes: tuple[str, ...]
    source_digest: str
    aggregation_algorithm_version: str
    aggregation_parameters: dict[str, Any]
    aggregation_time: datetime
    availability_basis: str
    source_data_zone: str
    aggregation_run_id: str


@dataclass(frozen=True)
class AggregationResult:
    """单根目标 K 线聚合结果（严格区分 COMPLETE 与 INCOMPLETE，禁止静默填补）。"""

    status: str  # "COMPLETE" | "INCOMPLETE"
    target_open: datetime
    target_close: datetime
    series_kind: str
    record: dict[str, Any] | None
    lineage: AggregationLineage | None
    missing_slots: tuple[datetime, ...] = ()
    reason: str | None = None
    content_changed: bool = True
    lineage_changed: bool = True
    business_hash: str | None = None


def _dec(val: Any, field_name: str) -> Decimal:
    return to_decimal(val, field_name=field_name)


class OHLCVAggregator:
    """纯确定性 Python / Decimal 多周期 OHLCV 聚合器（禁止 AI/LLM、禁止浮点、禁止静默填补）。"""

    def __init__(self, spec: TimeframeSpec, *, algorithm_version: str = AGGREGATION_ALGORITHM_VERSION) -> None:
        self.spec = spec
        self.algorithm_version = algorithm_version

    def aggregate_bucket(
        self,
        *,
        target_open: datetime,
        components: list[dict[str, Any]],
        data_zone: DataZone,
        aggregation_time: datetime | None = None,
        run_id: str | None = None,
        data_version: str = "v1",
        strict: bool = False,
        require_strict_pit_basis: bool = True,
    ) -> AggregationResult:
        t_open = _ensure_utc(target_open, "target_open")
        t_close = t_open + timedelta(seconds=self.spec.target_seconds)
        expected_slots = self.spec.expected_slots(t_open)
        expected_set = set(expected_slots)

        if not components:
            if strict:
                raise MissingComponentError(
                    f"目标周期 [{t_open.isoformat()}, {t_close.isoformat()}) 无任何来源 K 线"
                )
            return AggregationResult(
                status="INCOMPLETE",
                target_open=t_open,
                target_close=t_close,
                series_kind=SERIES_DERIVED_AGGREGATION,
                record=None,
                lineage=None,
                missing_slots=tuple(expected_slots),
                reason="NO_COMPONENTS",
            )

        # 校验来源一致性（禁止跨交易所、跨市场、跨标的、跨周期、跨可信模式、跨数据区域混合聚合）
        ref = components[0]
        exchange = str(ref["exchange"])
        market_type = str(ref["market_type"])
        symbol = str(ref["symbol"])
        basis = str(ref["availability_basis"])

        if require_strict_pit_basis and basis not in _STRICT_PIT_BASES:
            raise DataContractError(
                f"MTF-17: 禁止将非严格 PIT 来源 ({basis}) 聚合升级为正式可信序列"
            )

        # 仅保留属于当前目标时间槽的记录，同时严格校验每条记录的身份、完成状态与边界
        by_slot: dict[datetime, dict[str, Any]] = {}
        for raw in components:
            ev_t = _ensure_utc(raw["event_time"], "event_time")
            open_t = _ensure_utc(raw["open_time"], "open_time")
            close_t = _ensure_utc(raw["close_time"], "close_time")
            if str(raw["timeframe"]) != self.spec.source_timeframe:
                raise InvalidTimeframeError(
                    f"来源周期不匹配: 预期 {self.spec.source_timeframe}，实际 {raw['timeframe']}"
                )
            if str(raw["exchange"]) != exchange:
                raise DataContractError(f"禁止跨交易所混合聚合: {exchange} vs {raw['exchange']}")
            if str(raw["market_type"]) != market_type:
                raise DataContractError(f"禁止跨市场类型混合聚合: {market_type} vs {raw['market_type']}")
            if str(raw["symbol"]) != symbol:
                raise DataContractError(f"禁止跨标的混合聚合: {symbol} vs {raw['symbol']}")
            if str(raw["availability_basis"]) != basis:
                raise DataContractError(
                    f"禁止混拼不同可信来源模式: {basis} vs {raw['availability_basis']}"
                )
            if "data_zone" in raw and raw["data_zone"] is not None:
                raw_zone = raw["data_zone"].value if isinstance(raw["data_zone"], DataZone) else str(raw["data_zone"])
                if raw_zone != data_zone.value:
                    raise SecurityViolationError(
                        f"禁止跨数据区域聚合: {data_zone.value} vs {raw_zone}"
                    )
            if not raw.get("is_final", False):
                raise DataContractError(
                    f"MTF-11: 来源 K 线未完成 (is_final=False) ({ev_t.isoformat()})，禁止正式聚合"
                )
            if ev_t != open_t or close_t != open_t + timedelta(seconds=self.spec.source_seconds):
                raise DataContractError(
                    f"来源 K 线边界异常: event={ev_t.isoformat()}, open={open_t.isoformat()}, close={close_t.isoformat()}"
                )
            if int(open_t.timestamp()) % self.spec.source_seconds != 0 or open_t.microsecond != 0:
                raise InvalidTimeframeError(
                    f"来源 K 线 open_time ({open_t.isoformat()}) 未对齐周期 {self.spec.source_timeframe}"
                )
            if ev_t not in expected_set:
                continue

            # MTF-08 / MTF-10: 对同一时间槽的完全重复记录去重（不重复累计成交量）；
            # 若同一时间槽出现不同业务内容，明确拒绝或取最高版本（需调用方已先做 PIT 版本选择）
            if ev_t in by_slot:
                prev = by_slot[ev_t]
                prev_hash = str(prev.get("content_hash") or compute_business_hash("ohlcv", prev))
                cur_hash = str(raw.get("content_hash") or compute_business_hash("ohlcv", raw))
                if prev_hash != cur_hash:
                    raise DataContractError(
                        f"同一来源时间槽 {ev_t.isoformat()} 存在多条冲突修订，必须先执行 PIT 版本选择再聚合"
                    )
                # 完全重复 -> 保留首次 received_time 较早的证据
                prev_rx = _ensure_utc(prev["received_time"], "received_time")
                cur_rx = _ensure_utc(raw["received_time"], "received_time")
                if cur_rx < prev_rx:
                    by_slot[ev_t] = raw
            else:
                by_slot[ev_t] = raw

        missing_slots = tuple(s for s in expected_slots if s not in by_slot)
        if missing_slots:
            if strict:
                raise MissingComponentError(
                    f"MTF-09/10: 目标周期 [{t_open.isoformat()}, {t_close.isoformat()}) 缺失 {len(missing_slots)} 根来源 K 线"
                )
            return AggregationResult(
                status="INCOMPLETE",
                target_open=t_open,
                target_close=t_close,
                series_kind=SERIES_DERIVED_AGGREGATION,
                record=None,
                lineage=None,
                missing_slots=missing_slots,
                reason=f"MISSING_{len(missing_slots)}_COMPONENTS",
            )

        ordered = [by_slot[s] for s in expected_slots]

        # 确定性 Decimal OHLCV 聚合
        open_px = _dec(ordered[0]["open"], "open")
        close_px = _dec(ordered[-1]["close"], "close")
        high_px = max(_dec(r["high"], "high") for r in ordered)
        low_px = min(_dec(r["low"], "low") for r in ordered)
        volume = sum((_dec(r["volume"], "volume") for r in ordered), Decimal("0"))

        # 可选字段：仅当全部组成 K 线均非 None 时求和，严禁将缺失静默视为 0
        if all(r.get("quote_volume") is not None for r in ordered):
            quote_volume: str | None = str(
                quantize_money(
                    sum((_dec(r["quote_volume"], "quote_volume") for r in ordered), Decimal("0")),
                    field_name="quote_volume",
                )
            )
        else:
            quote_volume = None

        if all(r.get("trade_count") is not None for r in ordered):
            trade_count: int | None = sum(int(r["trade_count"]) for r in ordered)
        else:
            trade_count = None

        # PIT 时间语义计算（严禁目标 K 线早于任一组成来源或目标收盘时间）
        max_avail = max(_ensure_utc(r["available_time"], "available_time") for r in ordered)
        max_rx = max(_ensure_utc(r["received_time"], "received_time") for r in ordered)
        agg_ts = _ensure_utc(aggregation_time, "aggregation_time") if aggregation_time is not None else max(t_close, max_avail, max_rx)

        source_publish_time: datetime | None = None
        if basis == AvailabilityBasis.OBSERVED_LIVE.value:
            target_avail = max(t_close, max_avail, max_rx, agg_ts)
            target_rx = max(target_avail, agg_ts)
        elif basis == AvailabilityBasis.EXCHANGE_HISTORY_RECONSTRUCTED.value:
            if not all(r.get("source_publish_time") is not None for r in ordered):
                raise DataContractError("EXCHANGE_HISTORY_RECONSTRUCTED 聚合要求所有来源具备 source_publish_time")
            source_publish_time = max(_ensure_utc(r["source_publish_time"], "source_publish_time") for r in ordered)
            target_avail = max(t_close, max_avail, source_publish_time)
            target_rx = max(max_rx, agg_ts)
        else:
            target_avail = max(t_close, max_avail)
            target_rx = max(max_rx, agg_ts)

        raw_out = {
            "source": f"derived_agg:{self.spec.source_timeframe}->{self.spec.target_timeframe}:v{self.algorithm_version}",
            "exchange": exchange,
            "market_type": market_type,
            "symbol": symbol,
            "data_type": "ohlcv",
            "timeframe": self.spec.target_timeframe,
            "event_time": t_open,
            "open_time": t_open,
            "close_time": t_close,
            "available_time": target_avail,
            "received_time": target_rx,
            "source_publish_time": source_publish_time,
            "availability_basis": basis,
            "latency_model_version": ref.get("latency_model_version"),
            "data_version": data_version,
            "is_final": True,
            "open": str(quantize_price(open_px, field_name="open")),
            "high": str(quantize_price(high_px, field_name="high")),
            "low": str(quantize_price(low_px, field_name="low")),
            "close": str(quantize_price(close_px, field_name="close")),
            "volume": str(quantize_qty(volume, field_name="volume")),
            "quote_volume": quote_volume,
            "trade_count": trade_count,
        }
        validated = validate_market_row("ohlcv", raw_out)
        biz_hash = compute_business_hash("ohlcv", validated)

        rev_ids = tuple(str(r.get("revision_id") or "") for r in ordered)
        c_hashes = tuple(str(r.get("content_hash") or compute_business_hash("ohlcv", r)) for r in ordered)
        digest_payload = json.dumps(
            {
                "src_tf": self.spec.source_timeframe,
                "tgt_tf": self.spec.target_timeframe,
                "alg": self.algorithm_version,
                "hashes": list(c_hashes),
                "revs": list(rev_ids),
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        src_digest = hashlib.sha256(digest_payload.encode("utf-8")).hexdigest()

        lineage = AggregationLineage(
            source_timeframe=self.spec.source_timeframe,
            target_timeframe=self.spec.target_timeframe,
            source_event_count=len(ordered),
            expected_component_count=self.spec.expected_component_count,
            source_revision_ids=rev_ids,
            source_content_hashes=c_hashes,
            source_digest=src_digest,
            aggregation_algorithm_version=self.algorithm_version,
            aggregation_parameters={
                "source_timeframe": self.spec.source_timeframe,
                "target_timeframe": self.spec.target_timeframe,
                "strict_pit_basis": require_strict_pit_basis,
            },
            aggregation_time=agg_ts,
            availability_basis=basis,
            source_data_zone=data_zone.value,
            aggregation_run_id=run_id or f"agg_{uuid.uuid4().hex[:12]}",
        )
        return AggregationResult(
            status="COMPLETE",
            target_open=t_open,
            target_close=t_close,
            series_kind=SERIES_DERIVED_AGGREGATION,
            record=validated,
            lineage=lineage,
            business_hash=biz_hash,
        )


class AggregationService:
    """受控多周期聚合服务：先做 PIT 来源查询与权限校验，再聚合，支持修订去重与原生/派生隔离存储。"""

    def __init__(self, store: DuckDBParquetStore, *, algorithm_version: str = AGGREGATION_ALGORITHM_VERSION) -> None:
        self.store = store
        self.algorithm_version = algorithm_version
        # 派生序列内存/磁盘隔离存储：key = (exchange, market_type, symbol, source_tf, target_tf, basis, data_zone)
        # value = dict[target_open, list[AggregationResult]]（按版本保留历史，绝不覆盖 EXCHANGE_NATIVE）
        self._derived_history: dict[tuple[str, ...], dict[datetime, list[AggregationResult]]] = {}

    @property
    def derived_root(self) -> Path:
        return self.store.parquet_root / "_derived_aggregation"

    def aggregate_point_in_time(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        source_timeframe: str,
        target_timeframe: str,
        decision_time: datetime,
        actor_role: ActorRole,
        query_mode: PITQueryMode = PITQueryMode.OBSERVED_AS_OF,
        research_as_of: datetime | None = None,
        data_cutoff: datetime | None = None,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        aggregation_time: datetime | None = None,
        strict: bool = False,
        record_derived: bool = True,
    ) -> list[AggregationResult]:
        """MTF-12/13/19/22: 先严格按 PIT 与数据区域权限读取来源 K 线，再按目标 UTC 桶聚合。"""
        spec = TimeframeSpec(source_timeframe, target_timeframe)
        trusted_zone = self.store._authorize_formal_data_access(
            actor_role=actor_role,
            exchange=exchange,
            market_type=market_type,
            symbol=symbol,
            data_type="ohlcv",
            timeframe=source_timeframe,
        )
        PermissionGuard.assert_data_zone_access(actor_role, trusted_zone, DataAccessScope.RAW_DATASET)

        source_rows = self.store.query_point_in_time(
            exchange=exchange,
            market_type=market_type,
            symbol=symbol,
            data_type="ohlcv",
            timeframe=source_timeframe,
            decision_time=decision_time,
            actor_role=actor_role,
            query_mode=query_mode,
            research_as_of=research_as_of,
            data_cutoff=data_cutoff,
            start_time=start_time,
            end_time=end_time,
        )
        if not source_rows:
            return []

        buckets: dict[datetime, list[dict[str, Any]]] = {}
        for row in source_rows:
            b_open, _ = spec.target_bucket_for(row["event_time"])
            buckets.setdefault(b_open, []).append(row)

        agg = OHLCVAggregator(spec, algorithm_version=self.algorithm_version)
        run_id = f"agg_{uuid.uuid4().hex[:12]}"
        results: list[AggregationResult] = []
        for b_open in sorted(buckets):
            res = agg.aggregate_bucket(
                target_open=b_open,
                components=buckets[b_open],
                data_zone=trusted_zone,
                aggregation_time=aggregation_time,
                run_id=run_id,
                strict=strict,
                require_strict_pit_basis=True,
            )
            if record_derived and res.status == "COMPLETE" and res.record is not None and res.lineage is not None:
                res = self._store_derived_result(
                    exchange=exchange,
                    market_type=market_type,
                    symbol=symbol,
                    spec=spec,
                    result=res,
                )
            results.append(res)
        return results

    def _store_derived_result(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        spec: TimeframeSpec,
        result: AggregationResult,
    ) -> AggregationResult:
        assert result.record is not None and result.lineage is not None and result.business_hash is not None
        series_key = (
            exchange,
            market_type,
            symbol,
            spec.source_timeframe,
            spec.target_timeframe,
            result.lineage.availability_basis,
            result.lineage.source_data_zone,
        )
        hist = self._derived_history.setdefault(series_key, {}).setdefault(result.target_open, [])
        if not hist:
            hist.append(result)
            return result

        latest = hist[-1]
        biz_changed = latest.business_hash != result.business_hash
        lin_changed = latest.lineage is None or latest.lineage.source_digest != result.lineage.source_digest

        if not biz_changed and not lin_changed:
            # MTF-14: 完全相同输入重复聚合 -> 不生成重复业务版本
            return AggregationResult(
                status=latest.status,
                target_open=latest.target_open,
                target_close=latest.target_close,
                series_kind=SERIES_DERIVED_AGGREGATION,
                record=latest.record,
                lineage=latest.lineage,
                business_hash=latest.business_hash,
                content_changed=False,
                lineage_changed=False,
            )
        if not biz_changed and lin_changed:
            # MTF-21: 来源修订未改变最终 OHLCV -> 保持原业务版本号，仅更新血缘变化标记
            updated = AggregationResult(
                status=result.status,
                target_open=result.target_open,
                target_close=result.target_close,
                series_kind=SERIES_DERIVED_AGGREGATION,
                record=latest.record,
                lineage=result.lineage,
                business_hash=latest.business_hash,
                content_changed=False,
                lineage_changed=True,
            )
            hist.append(updated)
            return updated

        # 业务内容真正变化 -> 分配新修订版本 v(N+1)
        seen_versions = {int(h.record["data_version_num"]) for h in hist if h.record is not None}
        next_vnum = max(seen_versions) + 1
        new_raw = {
            k: v
            for k, v in result.record.items()
            if k not in {"content_hash", "revision_id", "data_version_num"}
        }
        new_raw["data_version"] = f"v{next_vnum}"
        validated = validate_market_row("ohlcv", new_raw)
        new_res = AggregationResult(
            status=result.status,
            target_open=result.target_open,
            target_close=result.target_close,
            series_kind=SERIES_DERIVED_AGGREGATION,
            record=validated,
            lineage=result.lineage,
            business_hash=compute_business_hash("ohlcv", validated),
            content_changed=True,
            lineage_changed=lin_changed,
        )
        hist.append(new_res)
        return new_res

    def query_derived_history(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        source_timeframe: str,
        target_timeframe: str,
        availability_basis: str,
        data_zone: DataZone,
        actor_role: ActorRole,
    ) -> list[AggregationResult]:
        """MTF-18/22: 独立查询派生序列（与 EXCHANGE_NATIVE 隔离，且受数据区域权限约束）。"""
        if data_zone == DataZone.SEALED_HOLDOUT and not self.store._allow_sealed_holdout_raw_for_tests:
            raise SecurityViolationError("正式封存原始数据派生序列默认关闭")
        PermissionGuard.assert_data_zone_access(actor_role, data_zone, DataAccessScope.RAW_DATASET)
        series_key = (
            exchange,
            market_type,
            symbol,
            source_timeframe,
            target_timeframe,
            availability_basis,
            data_zone.value,
        )
        buckets = self._derived_history.get(series_key, {})
        out: list[AggregationResult] = []
        for t_open in sorted(buckets):
            out.extend(buckets[t_open])
        return out


def reconcile_native_vs_derived(
    native_rows: list[dict[str, Any]],
    derived_rows: list[dict[str, Any]],
    *,
    compare_fields: tuple[str, ...] = ("open", "high", "low", "close", "volume", "quote_volume", "trade_count"),
) -> dict[str, Any]:
    """MTF-18: 原生 K 线与本地派生 K 线字段级对账工具（严禁静默覆盖任一序列）。"""
    native_map = {_ensure_utc(r["event_time"], "event_time"): r for r in native_rows}
    derived_map = {_ensure_utc(r["event_time"], "event_time"): r for r in derived_rows}
    all_times = sorted(set(native_map) | set(derived_map))

    diffs: list[dict[str, Any]] = []
    only_native: list[datetime] = []
    only_derived: list[datetime] = []
    matched = 0

    for ts in all_times:
        n_row = native_map.get(ts)
        d_row = derived_map.get(ts)
        if n_row is not None and d_row is None:
            only_native.append(ts)
            continue
        if d_row is not None and n_row is None:
            only_derived.append(ts)
            continue
        assert n_row is not None and d_row is not None
        field_diffs: dict[str, dict[str, Any]] = {}
        for f in compare_fields:
            nv = n_row.get(f)
            dv = d_row.get(f)
            if nv is None and dv is None:
                continue
            if nv is None or dv is None:
                field_diffs[f] = {"native": nv, "derived": dv}
                continue
            if f == "trade_count":
                if int(nv) != int(dv):
                    field_diffs[f] = {"native": int(nv), "derived": int(dv)}
            else:
                if _dec(nv, f) != _dec(dv, f):
                    field_diffs[f] = {"native": str(_dec(nv, f)), "derived": str(_dec(dv, f))}
        if field_diffs:
            diffs.append({"event_time": ts, "fields": field_diffs})
        else:
            matched += 1

    return {
        "matched_count": matched,
        "only_native": only_native,
        "only_derived": only_derived,
        "field_diffs": diffs,
        "is_reconciled": not diffs and not only_native and not only_derived,
    }
