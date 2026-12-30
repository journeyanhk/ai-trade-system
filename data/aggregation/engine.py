"""PHASE 2.4 确定性多周期 OHLCV 聚合、严格 PIT 可见性、来源血缘与原生/派生隔离。"""

from __future__ import annotations

import copy
import hashlib
import json
import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable

from core.security import ActorRole, DataAccessScope, DataZone, PermissionGuard, SecurityViolationError
from core.time_utils import utc_now
from core.types import quantize_money, quantize_price, quantize_qty, to_decimal
from data.aggregation.store import DerivedBarStore, make_derived_series_key
from data.contracts import (
    AvailabilityBasis,
    DataContractError,
    TIMEFRAME_SECONDS,
    compute_business_hash,
    validate_market_row,
)
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode

_AUDIT_ALLOWED_ROLES = {ActorRole.SYSTEM_CORE, ActorRole.RISK_ENGINE, ActorRole.VALIDATION_RUNNER}
_PUBLISH_ALLOWED_ROLES = {ActorRole.SYSTEM_CORE}
_QUERY_EXTRA_META_FIELDS = {"query_mode", "dataset_version_id", "data_zone"}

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

        # 仅保留属于当前目标时间槽的记录，同时严格校验每条记录的完整契约、身份、完成状态与边界
        by_slot: dict[datetime, dict[str, Any]] = {}
        for raw in components:
            if "data_zone" in raw and raw["data_zone"] is not None:
                raw_zone = raw["data_zone"].value if isinstance(raw["data_zone"], DataZone) else str(raw["data_zone"])
                if raw_zone != data_zone.value:
                    raise SecurityViolationError(
                        f"禁止跨数据区域聚合: {data_zone.value} vs {raw_zone}"
                    )
            if str(raw.get("data_type", "")) != "ohlcv":
                raise DataContractError(
                    f"R2-P1-01: 非法的来源 data_type={raw.get('data_type')!r}，仅允许 'ohlcv'"
                )
            if not isinstance(raw.get("is_final"), bool) or not raw.get("is_final", False):
                raise DataContractError(
                    f"MTF-11: 来源 K 线未完成 (is_final={raw.get('is_final')!r})，禁止正式聚合"
                )
            # R2-P1-01: 分离 DuckDB 查询附加元数据并执行完整 OHLCV 契约及 content_hash/revision_id 一致性校验
            clean_in = {k: v for k, v in raw.items() if k not in _QUERY_EXTRA_META_FIELDS}
            if "data_version_num" in clean_in and "data_version" in clean_in:
                from data.contracts import parse_data_version_num
                if int(clean_in["data_version_num"]) != parse_data_version_num(clean_in["data_version"]):
                    raise DataContractError(
                        f"R2-P1-01: data_version_num ({clean_in['data_version_num']}) 与 data_version ({clean_in['data_version']}) 不一致"
                    )
            clean_in.pop("data_version_num", None)
            validated_comp = validate_market_row("ohlcv", clean_in)
            ev_t = _ensure_utc(validated_comp["event_time"], "event_time")
            open_t = _ensure_utc(validated_comp["open_time"], "open_time")
            close_t = _ensure_utc(validated_comp["close_time"], "close_time")
            if str(validated_comp["timeframe"]) != self.spec.source_timeframe:
                raise InvalidTimeframeError(
                    f"来源周期不匹配: 预期 {self.spec.source_timeframe}，实际 {validated_comp['timeframe']}"
                )
            if str(validated_comp["exchange"]) != exchange:
                raise DataContractError(f"禁止跨交易所混合聚合: {exchange} vs {validated_comp['exchange']}")
            if str(validated_comp["market_type"]) != market_type:
                raise DataContractError(f"禁止跨市场类型混合聚合: {market_type} vs {validated_comp['market_type']}")
            if str(validated_comp["symbol"]) != symbol:
                raise DataContractError(f"禁止跨标的混合聚合: {symbol} vs {validated_comp['symbol']}")
            if str(validated_comp["availability_basis"]) != basis:
                raise DataContractError(
                    f"禁止混拼不同可信来源模式: {basis} vs {validated_comp['availability_basis']}"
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

            # P1-03 / MTF-R1-18: 强制基于已校验业务字段重算哈希
            cur_biz_hash = compute_business_hash("ohlcv", validated_comp)
            if ev_t in by_slot:
                prev = by_slot[ev_t]
                prev_biz_hash = compute_business_hash("ohlcv", prev)
                if prev_biz_hash != cur_biz_hash:
                    raise DataContractError(
                        f"同一来源时间槽 {ev_t.isoformat()} 存在多条冲突修订，必须先执行 PIT 版本选择再聚合"
                    )
                prev_rx = _ensure_utc(prev["received_time"], "received_time")
                cur_rx = _ensure_utc(validated_comp["received_time"], "received_time")
                if cur_rx < prev_rx:
                    by_slot[ev_t] = validated_comp
            else:
                by_slot[ev_t] = validated_comp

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
    """受控多周期聚合服务：分离只读计算、正式物化发布、正式派生 PIT 读取与受控审计历史。"""

    def __init__(
        self,
        store: DuckDBParquetStore,
        *,
        algorithm_version: str = AGGREGATION_ALGORITHM_VERSION,
        clock_fn: Callable[[], datetime] | None = None,
    ) -> None:
        self.store = store
        self.algorithm_version = algorithm_version
        self._clock_fn = clock_fn or utc_now
        self._tls = threading.local()
        self.derived_store = DerivedBarStore(self.derived_root)

    @property
    def derived_root(self) -> Path:
        return self.store.parquet_root / "_derived_aggregation"

    def _effective_cutoff(
        self,
        *,
        decision_time: datetime,
        research_as_of: datetime | None,
        data_cutoff: datetime | None,
    ) -> datetime:
        cutoff = _ensure_utc(decision_time, "decision_time")
        if research_as_of is not None:
            cutoff = min(cutoff, _ensure_utc(research_as_of, "research_as_of"))
        if data_cutoff is not None:
            cutoff = min(cutoff, _ensure_utc(data_cutoff, "data_cutoff"))
        return cutoff

    def _build_lineage_obj(self, lin: dict[str, Any]) -> AggregationLineage:
        return AggregationLineage(
            source_timeframe=lin["source_timeframe"],
            target_timeframe=lin["target_timeframe"],
            source_event_count=int(lin["source_event_count"]),
            expected_component_count=int(lin["expected_component_count"]),
            source_revision_ids=tuple(lin.get("source_revision_ids", ())),
            source_content_hashes=tuple(lin.get("source_content_hashes", ())),
            source_digest=lin["source_digest"],
            aggregation_algorithm_version=lin["aggregation_algorithm_version"],
            aggregation_parameters=copy.deepcopy(lin.get("aggregation_parameters", {})),
            aggregation_time=lin["aggregation_time"],
            availability_basis=lin["availability_basis"],
            source_data_zone=lin["source_data_zone"],
            aggregation_run_id=lin["aggregation_run_id"],
        )

    def _target_buckets_for_range(
        self,
        *,
        spec: TimeframeSpec,
        source_rows: list[dict[str, Any]],
        start_time: datetime | None,
        end_time: datetime | None,
    ) -> list[datetime]:
        if start_time is not None and end_time is not None:
            s_utc = _ensure_utc(start_time, "start_time")
            e_utc = _ensure_utc(end_time, "end_time")
            if s_utc >= e_utc:
                raise InvalidTimeframeError("start_time 必须严格早于 end_time")
            for label, dt in (("start_time", s_utc), ("end_time", e_utc)):
                if int(dt.timestamp()) % spec.target_seconds != 0 or dt.microsecond != 0:
                    raise InvalidTimeframeError(
                        f"{label} ({dt.isoformat()}) 未对齐目标周期 {spec.target_timeframe} UTC 边界"
                    )
            step = timedelta(seconds=spec.target_seconds)
            out: list[datetime] = []
            cur = s_utc
            while cur < e_utc:
                out.append(cur)
                cur += step
            return out
        return sorted({spec.target_bucket_for(r["event_time"])[0] for r in source_rows})

    def compute_as_of(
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
    ) -> list[AggregationResult]:
        """P0-02: 纯只读历史按需计算（零副作用，绝不写入正式派生存储）。"""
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

        # P1-01: 半开区间 [start_time, end_time) 上界减去 1us 避免 04:00 来源记录进入 [00:00, 04:00)
        q_end = (_ensure_utc(end_time, "end_time") - timedelta(microseconds=1)) if end_time is not None else None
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
            end_time=q_end,
        )
        bucket_opens = self._target_buckets_for_range(
            spec=spec, source_rows=source_rows, start_time=start_time, end_time=end_time
        )
        if not bucket_opens:
            return []

        buckets: dict[datetime, list[dict[str, Any]]] = {b: [] for b in bucket_opens}
        for row in source_rows:
            b_open, _ = spec.target_bucket_for(row["event_time"])
            if b_open in buckets:
                buckets[b_open].append(row)

        agg = OHLCVAggregator(spec, algorithm_version=self.algorithm_version)
        run_id = f"agg_{uuid.uuid4().hex[:12]}"
        results: list[AggregationResult] = []
        captured_state: dict[datetime, dict[str, dict[str, Any]]] = {}
        for b_open in bucket_opens:
            comp_list = buckets[b_open]
            res = agg.aggregate_bucket(
                target_open=b_open,
                components=comp_list,
                data_zone=trusted_zone,
                aggregation_time=aggregation_time,
                run_id=run_id,
                strict=strict,
                require_strict_pit_basis=True,
            )
            if res.status == "COMPLETE":
                b_state: dict[str, dict[str, Any]] = {}
                for sr in comp_list:
                    slot_iso = _ensure_utc(sr["event_time"], "event_time").isoformat()
                    b_state[slot_iso] = {
                        "data_version_num": int(sr["data_version_num"]),
                        "received_time": _ensure_utc(sr["received_time"], "received_time").isoformat(),
                        "source_publish_time": (
                            _ensure_utc(sr["source_publish_time"], "source_publish_time").isoformat()
                            if sr.get("source_publish_time") is not None
                            else None
                        ),
                        "revision_id": str(sr["revision_id"]),
                        "content_hash": str(sr["content_hash"]),
                    }
                captured_state[b_open] = b_state
            results.append(res)
        self._tls.last_computed_component_state = captured_state
        return results

    def _authorize_formal_publish(self, actor_role: ActorRole) -> None:
        if actor_role not in _PUBLISH_ALLOWED_ROLES:
            raise SecurityViolationError(
                f"R2-P0-03: 角色 {actor_role.value} 禁止正式发布派生行情，仅允许 {sorted(r.value for r in _PUBLISH_ALLOWED_ROLES)}"
            )

    def materialize_derived_bars(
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
        strict: bool = False,
    ) -> list[AggregationResult]:
        """P0-01/02/03 & R2-P0-01/02/03/04: 正式派生物化发布（独立发布权限、计算完成后取时、反序防回退）。"""
        self._authorize_formal_publish(actor_role)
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

        # R2-P0-01: 先记录开始时间 -> 执行计算 -> 计算完成后获取 actual_completed_at
        aggregation_started_at = _ensure_utc(self._clock_fn(), "aggregation_started_at")
        computed = self.compute_as_of(
            exchange=exchange,
            market_type=market_type,
            symbol=symbol,
            source_timeframe=source_timeframe,
            target_timeframe=target_timeframe,
            decision_time=decision_time,
            actor_role=actor_role,
            query_mode=query_mode,
            research_as_of=research_as_of,
            data_cutoff=data_cutoff,
            start_time=start_time,
            end_time=end_time,
            strict=strict,
        )
        actual_completed_at = _ensure_utc(self._clock_fn(), "actual_aggregation_completed_at")

        # FINAL-GATE-01-A: 直接基于 compute_as_of 返回的同一次查询/校验组件构建 source_component_state，
        # 禁止二次调用 store.query_point_in_time 产生混合快照竞态。
        comp_state_by_bucket: dict[datetime, dict[str, dict[str, Any]]] = {}
        for res in computed:
            if res.status != "COMPLETE" or res.lineage is None:
                continue
            expected_slots = spec.expected_slots(res.target_open)
            slot_state: dict[str, dict[str, Any]] = {}
            for slot_dt, rev_id, chash in zip(
                expected_slots, res.lineage.source_revision_ids, res.lineage.source_content_hashes
            ):
                # Parse data_version_num from the validated component record's hash/version stored via lineage
                slot_state[slot_dt.isoformat()] = {
                    "data_version_num": 0,
                    "received_time": None,
                    "source_publish_time": None,
                    "revision_id": str(rev_id),
                    "content_hash": str(chash),
                }
            comp_state_by_bucket[res.target_open] = slot_state

        # Attach exact per-slot data_version_num/received_time/source_publish_time captured during the single query (thread-local)
        last_state = getattr(self._tls, "last_computed_component_state", None)
        if last_state:
            for b_open, exact_state in last_state.items():
                if b_open in comp_state_by_bucket:
                    comp_state_by_bucket[b_open] = exact_state

        published: list[AggregationResult] = []
        for res in computed:
            if res.status != "COMPLETE" or res.record is None or res.lineage is None or res.business_hash is None:
                published.append(res)
                continue
            basis = res.lineage.availability_basis
            skey = make_derived_series_key(
                exchange=exchange,
                market_type=market_type,
                symbol=symbol,
                data_type="ohlcv",
                source_timeframe=source_timeframe,
                target_timeframe=target_timeframe,
                availability_basis=basis,
                trusted_data_zone=trusted_zone.value,
                algorithm_version=self.algorithm_version,
            )
            working_rec = copy.deepcopy(res.record)
            if basis == AvailabilityBasis.OBSERVED_LIVE.value:
                working_rec["available_time"] = max(working_rec["available_time"], actual_completed_at)
                working_rec["received_time"] = max(working_rec["available_time"], actual_completed_at)
            # R2-P0-04: MARKET_AS_OF 与 OBSERVED_AS_OF 的独立血缘可见时间均使用完整目标 available_time
            lin_avail = working_rec["available_time"]
            lin_dict = {
                "source_timeframe": res.lineage.source_timeframe,
                "target_timeframe": res.lineage.target_timeframe,
                "source_event_count": res.lineage.source_event_count,
                "expected_component_count": res.lineage.expected_component_count,
                "source_revision_ids": list(res.lineage.source_revision_ids),
                "source_content_hashes": list(res.lineage.source_content_hashes),
                "source_digest": res.lineage.source_digest,
                "aggregation_algorithm_version": res.lineage.aggregation_algorithm_version,
                "aggregation_parameters": copy.deepcopy(res.lineage.aggregation_parameters),
                "aggregation_started_at": aggregation_started_at,
                "aggregation_time": actual_completed_at,
                "availability_basis": basis,
                "source_data_zone": trusted_zone.value,
                "aggregation_run_id": res.lineage.aggregation_run_id,
            }
            rec_out, lin_out, c_chg, l_chg = self.derived_store.publish_revision(
                series_key=skey,
                target_open=res.target_open,
                target_close=res.target_close,
                record=working_rec,
                lineage_dict=lin_dict,
                business_hash=res.business_hash,
                source_digest=res.lineage.source_digest,
                materialized_at=actual_completed_at,
                lineage_available_time=lin_avail,
                clock_fn=self._clock_fn,
                source_component_state=comp_state_by_bucket.get(res.target_open),
            )
            published.append(
                AggregationResult(
                    status="COMPLETE",
                    target_open=res.target_open,
                    target_close=res.target_close,
                    series_kind=SERIES_DERIVED_AGGREGATION,
                    record=rec_out,
                    lineage=self._build_lineage_obj(lin_out),
                    business_hash=compute_business_hash("ohlcv", rec_out),
                    content_changed=c_chg,
                    lineage_changed=l_chg,
                )
            )
        return published

    def query_derived_point_in_time(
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
    ) -> list[AggregationResult]:
        """P0-04 / P1-02 / R2-P1-02: 正式派生 PIT 读取（严格模式白名单、可信数据区域鉴权、无未来兜底）。"""
        if query_mode == PITQueryMode.EXPLORATORY_ESTIMATED:
            raise NotImplementedError("EXPLORATORY_ESTIMATED 派生查询尚未开放")
        if query_mode == PITQueryMode.OBSERVED_AS_OF:
            basis = AvailabilityBasis.OBSERVED_LIVE.value
        elif query_mode == PITQueryMode.MARKET_AS_OF:
            basis = AvailabilityBasis.EXCHANGE_HISTORY_RECONSTRUCTED.value
        else:
            raise DataContractError(f"R2-P1-02: 非法的 PITQueryMode: {query_mode!r}")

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

        eff_cutoff = self._effective_cutoff(
            decision_time=decision_time, research_as_of=research_as_of, data_cutoff=data_cutoff
        )
        skey = make_derived_series_key(
            exchange=exchange,
            market_type=market_type,
            symbol=symbol,
            data_type="ohlcv",
            source_timeframe=source_timeframe,
            target_timeframe=target_timeframe,
            availability_basis=basis,
            trusted_data_zone=trusted_zone.value,
            algorithm_version=self.algorithm_version,
        )
        rows = self.derived_store.query_point_in_time(
            series_key=skey,
            availability_basis=basis,
            effective_cutoff=eff_cutoff,
            start_time=start_time,
            end_time=end_time,
        )
        return [
            AggregationResult(
                status="COMPLETE",
                target_open=rec["open_time"],
                target_close=rec["close_time"],
                series_kind=SERIES_DERIVED_AGGREGATION,
                record=rec,
                lineage=self._build_lineage_obj(lin) if lin else None,
                business_hash=bhash,
                content_changed=False,
                lineage_changed=False,
            )
            for rec, lin, bhash in rows
        ]

    def query_derived_lineage_audit(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        source_timeframe: str,
        target_timeframe: str,
        availability_basis: str,
        actor_role: ActorRole,
        target_open: datetime | None = None,
    ) -> list[dict[str, Any]]:
        """R2-P1-02 / MTF-R2-11: 受控完整血缘事件审计（拒绝普通研究角色）。"""
        if actor_role not in _AUDIT_ALLOWED_ROLES:
            raise SecurityViolationError(
                f"角色 {actor_role.value} 禁止访问完整派生血缘审计历史，请使用 query_derived_point_in_time"
            )
        trusted_zone = self.store._authorize_formal_data_access(
            actor_role=actor_role,
            exchange=exchange,
            market_type=market_type,
            symbol=symbol,
            data_type="ohlcv",
            timeframe=source_timeframe,
        )
        skey = make_derived_series_key(
            exchange=exchange,
            market_type=market_type,
            symbol=symbol,
            data_type="ohlcv",
            source_timeframe=source_timeframe,
            target_timeframe=target_timeframe,
            availability_basis=availability_basis,
            trusted_data_zone=trusted_zone.value,
            algorithm_version=self.algorithm_version,
        )
        return self.derived_store.query_lineage_audit(series_key=skey, target_open=target_open)

    def query_derived_revision_audit(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        source_timeframe: str,
        target_timeframe: str,
        availability_basis: str,
        actor_role: ActorRole,
        target_open: datetime | None = None,
    ) -> list[AggregationResult]:
        """P0-04 / MTF-R1-20: 受控完整修订审计接口（拒绝普通研究角色）。"""
        if actor_role not in _AUDIT_ALLOWED_ROLES:
            raise SecurityViolationError(
                f"角色 {actor_role.value} 禁止访问派生完整修订审计历史，请使用 query_derived_point_in_time"
            )
        trusted_zone = self.store._authorize_formal_data_access(
            actor_role=actor_role,
            exchange=exchange,
            market_type=market_type,
            symbol=symbol,
            data_type="ohlcv",
            timeframe=source_timeframe,
        )
        skey = make_derived_series_key(
            exchange=exchange,
            market_type=market_type,
            symbol=symbol,
            data_type="ohlcv",
            source_timeframe=source_timeframe,
            target_timeframe=target_timeframe,
            availability_basis=availability_basis,
            trusted_data_zone=trusted_zone.value,
            algorithm_version=self.algorithm_version,
        )
        rows = self.derived_store.query_revision_audit(series_key=skey, target_open=target_open)
        return [
            AggregationResult(
                status="COMPLETE",
                target_open=rec["open_time"],
                target_close=rec["close_time"],
                series_kind=SERIES_DERIVED_AGGREGATION,
                record=rec,
                lineage=self._build_lineage_obj(lin) if lin else None,
                business_hash=bhash,
                content_changed=False,
                lineage_changed=False,
            )
            for rec, lin, bhash in rows
        ]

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
        record_derived: bool = False,
    ) -> list[AggregationResult]:
        """兼容入口：默认纯只读无副作用（record_derived=False）；需正式发布请调用 materialize_derived_bars。"""
        if record_derived:
            return self.materialize_derived_bars(
                exchange=exchange,
                market_type=market_type,
                symbol=symbol,
                source_timeframe=source_timeframe,
                target_timeframe=target_timeframe,
                decision_time=decision_time,
                actor_role=actor_role,
                query_mode=query_mode,
                research_as_of=research_as_of,
                data_cutoff=data_cutoff,
                start_time=start_time,
                end_time=end_time,
                strict=strict,
            )
        return self.compute_as_of(
            exchange=exchange,
            market_type=market_type,
            symbol=symbol,
            source_timeframe=source_timeframe,
            target_timeframe=target_timeframe,
            decision_time=decision_time,
            actor_role=actor_role,
            query_mode=query_mode,
            research_as_of=research_as_of,
            data_cutoff=data_cutoff,
            start_time=start_time,
            end_time=end_time,
            aggregation_time=aggregation_time,
            strict=strict,
        )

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
        """兼容受控审计接口：严禁普通研究角色直接读取未裁剪全部修订。"""
        if data_zone == DataZone.SEALED_HOLDOUT and not self.store._allow_sealed_holdout_raw_for_tests:
            raise SecurityViolationError("正式封存原始数据派生序列默认关闭")
        if actor_role not in _AUDIT_ALLOWED_ROLES:
            raise SecurityViolationError(
                f"角色 {actor_role.value} 禁止访问完整派生修订历史，请使用 query_derived_point_in_time"
            )
        return self.query_derived_revision_audit(
            exchange=exchange,
            market_type=market_type,
            symbol=symbol,
            source_timeframe=source_timeframe,
            target_timeframe=target_timeframe,
            availability_basis=availability_basis,
            actor_role=actor_role,
        )


def reconcile_native_vs_derived(
    native_rows: list[dict[str, Any]],
    derived_rows: list[dict[str, Any]],
    *,
    compare_fields: tuple[str, ...] = ("open", "high", "low", "close", "volume", "quote_volume", "trade_count"),
) -> dict[str, Any]:
    """MTF-18 / P1-04 / MTF-R1-19: 原生与派生 K 线完整市场身份字段级对账（拒绝歧义与跨标的混拼）。"""
    if not native_rows and not derived_rows:
        return {
            "status": "NO_DATA",
            "matched_count": 0,
            "only_native": [],
            "only_derived": [],
            "field_diffs": [],
            "is_reconciled": False,
        }

    def _index_rows(rows: list[dict[str, Any]], label: str) -> dict[tuple[str, ...], dict[str, Any]]:
        out: dict[tuple[str, ...], dict[str, Any]] = {}
        for r in rows:
            ev_t = _ensure_utc(r["event_time"], "event_time")
            key = (
                str(r["exchange"]),
                str(r["market_type"]),
                str(r["symbol"]),
                str(r["data_type"]),
                str(r["timeframe"]),
                ev_t.isoformat(),
            )
            if key in out:
                raise DataContractError(
                    f"P1-04 对账拒绝歧义输入: {label} 存在重复市场事件/多修订 {key}"
                )
            out[key] = r
        return out

    native_map = _index_rows(native_rows, "native")
    derived_map = _index_rows(derived_rows, "derived")

    # 校验两集合若均非空，其市场系列身份 (exchange, market_type, symbol, data_type, timeframe) 必须一致
    n_series = {k[:5] for k in native_map}
    d_series = {k[:5] for k in derived_map}
    if n_series and d_series and n_series != d_series:
        raise DataContractError(
            f"P1-04 对账拒绝跨市场/跨标的身份不匹配: native={n_series} vs derived={d_series}"
        )

    all_keys = sorted(set(native_map) | set(derived_map))
    diffs: list[dict[str, Any]] = []
    only_native: list[datetime] = []
    only_derived: list[datetime] = []
    matched = 0

    for key in all_keys:
        ts = datetime.fromisoformat(key[5]).astimezone(timezone.utc)
        n_row = native_map.get(key)
        d_row = derived_map.get(key)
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
        "status": "RECONCILED" if (not diffs and not only_native and not only_derived) else "DIFF_FOUND",
        "matched_count": matched,
        "only_native": only_native,
        "only_derived": only_derived,
        "field_diffs": diffs,
        "is_reconciled": not diffs and not only_native and not only_derived,
    }
