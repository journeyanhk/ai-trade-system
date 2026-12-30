"""PHASE 2.6 确定性数据质量检测器（到期槽位、双截止 PIT、子类型隔离、重复/修订分离、新鲜度/心跳/价差异常）。"""

from __future__ import annotations

import hashlib
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from statistics import median
from typing import Any, Mapping, Sequence

from core.security import ActorRole
from data.contracts import DataContractError, TIMEFRAME_SECONDS, parse_data_version_num
from data.validation.models import (
    AnomalySeverity,
    AnomalyType,
    DataAnomalyEvent,
    DataQualityReport,
    DataQualityStatus,
    compute_quality_input_evidence_digest,
    require_utc,
)

DETECTOR_VERSION = "dq_v2"


def _to_dec(val: Any) -> Decimal | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        d = val if isinstance(val, Decimal) else Decimal(str(val))
    except (InvalidOperation, ValueError, TypeError):
        return None
    return d


def _require_nonneg_dec(val: Any, name: str) -> Decimal:
    if isinstance(val, bool):
        raise DataContractError(f"PHASE 2.6: 阈值 {name!r} 禁止 bool")
    d = _to_dec(val)
    if d is None or not d.is_finite() or d < Decimal("0"):
        raise DataContractError(f"PHASE 2.6: 阈值 {name!r} 必须为有限非负数: {val!r}")
    return d


def compute_spread_bps(bid: Decimal | str, ask: Decimal | str) -> Decimal:
    """P26-P1-01: 确定性相对价差计算 mid=(bid+ask)/2, spread_bps=(ask-bid)/mid*10000。"""
    b = _require_nonneg_dec(bid, "bid")
    a = _require_nonneg_dec(ask, "ask")
    if b <= Decimal("0") or a < b:
        raise DataContractError(f"P26-P1-01: 非法盘口买卖价 bid={bid!r}, ask={ask!r}")
    mid = (b + a) / Decimal("2")
    return ((a - b) / mid) * Decimal("10000")
def _parse_utc(val: Any, field_name: str) -> datetime:
    if isinstance(val, datetime):
        return require_utc(val, field_name)
    if isinstance(val, str):
        return require_utc(datetime.fromisoformat(val), field_name)
    raise DataContractError(f"PHASE 2.6: 无法解析时间字段 {field_name!r}: {val!r}")


class DataQualityMonitor:
    """确定性行情数据质量与异常监控器（纯 Decimal 计算、禁止静默填补缺失值）。"""

    def __init__(
        self,
        *,
        max_latency_seconds: Decimal = Decimal("120"),
        max_jump_ratio: Decimal = Decimal("0.20"),
        max_consecutive_zero_vol: int = 3,
        min_healthy_completeness: Decimal = Decimal("0.95"),
        max_clock_skew_seconds: Decimal = Decimal("5"),
        receive_grace_seconds: Decimal = Decimal("0"),
        max_realtime_stale_seconds: Decimal = Decimal("60"),
        max_heartbeat_gap_seconds: Decimal = Decimal("120"),
        abnormal_spread_multiplier: Decimal = Decimal("5"),
        min_spread_samples: int = 5,
        spread_baseline_lookback_seconds: int = 3600,
    ) -> None:
        self.max_latency_seconds = _require_nonneg_dec(max_latency_seconds, "max_latency_seconds")
        self.max_jump_ratio = _require_nonneg_dec(max_jump_ratio, "max_jump_ratio")
        if self.max_jump_ratio <= Decimal("0"):
            raise DataContractError("max_jump_ratio 必须为正数")
        if isinstance(max_consecutive_zero_vol, bool) or not isinstance(max_consecutive_zero_vol, int) or max_consecutive_zero_vol < 1:
            raise DataContractError("max_consecutive_zero_vol 必须为严格正整数")
        self.max_consecutive_zero_vol = max_consecutive_zero_vol
        self.min_healthy_completeness = _require_nonneg_dec(min_healthy_completeness, "min_healthy_completeness")
        if self.min_healthy_completeness > Decimal("1"):
            raise DataContractError("min_healthy_completeness 必须在 [0, 1] 范围内")
        self.max_clock_skew_seconds = _require_nonneg_dec(max_clock_skew_seconds, "max_clock_skew_seconds")
        self.receive_grace_seconds = _require_nonneg_dec(receive_grace_seconds, "receive_grace_seconds")
        self.max_realtime_stale_seconds = _require_nonneg_dec(max_realtime_stale_seconds, "max_realtime_stale_seconds")
        self.max_heartbeat_gap_seconds = _require_nonneg_dec(max_heartbeat_gap_seconds, "max_heartbeat_gap_seconds")
        self.abnormal_spread_multiplier = _require_nonneg_dec(abnormal_spread_multiplier, "abnormal_spread_multiplier")
        if self.abnormal_spread_multiplier <= Decimal("0"):
            raise DataContractError("abnormal_spread_multiplier 必须为正数")
        if isinstance(min_spread_samples, bool) or not isinstance(min_spread_samples, int) or min_spread_samples < 1:
            raise DataContractError("min_spread_samples 必须为严格正整数")
        self.min_spread_samples = min_spread_samples
        if (
            isinstance(spread_baseline_lookback_seconds, bool)
            or not isinstance(spread_baseline_lookback_seconds, int)
            or spread_baseline_lookback_seconds < 1
        ):
            raise DataContractError("spread_baseline_lookback_seconds 必须为严格正整数")
        self.spread_baseline_lookback_seconds = spread_baseline_lookback_seconds

    def threshold_policy_digest(self) -> str:
        """P26-P1-02: 生成当前全部生效风控/质量阈值的确定性摘要。"""
        raw = "|".join([
            f"max_latency_seconds={self.max_latency_seconds}",
            f"max_jump_ratio={self.max_jump_ratio}",
            f"max_consecutive_zero_vol={self.max_consecutive_zero_vol}",
            f"min_healthy_completeness={self.min_healthy_completeness}",
            f"max_clock_skew_seconds={self.max_clock_skew_seconds}",
            f"receive_grace_seconds={self.receive_grace_seconds}",
            f"max_realtime_stale_seconds={self.max_realtime_stale_seconds}",
            f"max_heartbeat_gap_seconds={self.max_heartbeat_gap_seconds}",
            f"abnormal_spread_multiplier={self.abnormal_spread_multiplier}",
            f"min_spread_samples={self.min_spread_samples}",
            f"spread_baseline_lookback_seconds={self.spread_baseline_lookback_seconds}",
        ])
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]

    def check_clock_skew(
        self,
        *,
        exchange: str,
        market_type: str,
        offset_seconds: Decimal | float,
        detected_at: datetime,
    ) -> DataAnomalyEvent | None:
        det = require_utc(detected_at, "detected_at")
        off = abs(_require_nonneg_dec(abs(Decimal(str(offset_seconds))), "offset_seconds"))
        if off > self.max_clock_skew_seconds:
            return DataAnomalyEvent(
                anomaly_type=AnomalyType.CLOCK_SKEW,
                severity=AnomalySeverity.CRITICAL if off > self.max_clock_skew_seconds * Decimal("2") else AnomalySeverity.WARNING,
                exchange=exchange, market_type=market_type, symbol="ALL",
                data_type="system_clock", timeframe="realtime",
                event_time=det, detected_at=det,
                details=f"交易所时钟偏移 {off}s 超过阈值 {self.max_clock_skew_seconds}s",
                metric_value=off, threshold=self.max_clock_skew_seconds,
            )
        return None

    def check_realtime_freshness(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        data_type: str,
        last_event_time: datetime,
        now: datetime,
    ) -> DataAnomalyEvent | None:
        """P26-P1-01: 实时行情过期检测（默认 60s，仅用于实时 snapshot，不套用于历史 K 线）。"""
        last_dt = require_utc(last_event_time, "last_event_time")
        now_dt = require_utc(now, "now")
        if last_dt > now_dt:
            raise DataContractError(
                f"P26-P1-01: 实时行情时间 {last_dt.isoformat()} 晚于当前时间 {now_dt.isoformat()}（禁止负年龄被视为新鲜）"
            )
        age = Decimal(str((now_dt - last_dt).total_seconds()))
        if age > self.max_realtime_stale_seconds:
            return DataAnomalyEvent(
                anomaly_type=AnomalyType.STALE_MARKET_DATA,
                severity=AnomalySeverity.CRITICAL,
                exchange=exchange, market_type=market_type, symbol=symbol,
                data_type=data_type, timeframe="snapshot",
                event_time=last_dt, detected_at=now_dt,
                details=f"实时行情已过期 {age}s（阈值 {self.max_realtime_stale_seconds}s）",
                metric_value=age, threshold=self.max_realtime_stale_seconds,
            )
        return None

    def check_heartbeat(
        self,
        *,
        exchange: str,
        market_type: str,
        last_heartbeat_time: datetime,
        now: datetime,
    ) -> DataAnomalyEvent | None:
        """P26-P1-01: 采集心跳超时检测（默认 120s）。"""
        hb = require_utc(last_heartbeat_time, "last_heartbeat_time")
        now_dt = require_utc(now, "now")
        if hb > now_dt:
            raise DataContractError(
                f"P26-P1-01: 采集心跳时间 {hb.isoformat()} 晚于当前时间 {now_dt.isoformat()}（禁止负年龄被视为正常）"
            )
        gap = Decimal(str((now_dt - hb).total_seconds()))
        if gap > self.max_heartbeat_gap_seconds:
            return DataAnomalyEvent(
                anomaly_type=AnomalyType.HEARTBEAT_TIMEOUT,
                severity=AnomalySeverity.CRITICAL,
                exchange=exchange, market_type=market_type, symbol="ALL",
                data_type="heartbeat", timeframe="realtime",
                event_time=hb, detected_at=now_dt,
                details=f"采集心跳失联 {gap}s（阈值 {self.max_heartbeat_gap_seconds}s）",
                metric_value=gap, threshold=self.max_heartbeat_gap_seconds,
            )
        return None

    def check_spread_anomaly(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        current_spread: Decimal,
        current_time: datetime,
        historical_samples: Sequence[Mapping[str, Any]],
        decision_time: datetime,
        min_samples: int | None = None,
        require_explicit_times: bool = False,
    ) -> DataAnomalyEvent | None:
        """P26-P1-01: 5 倍异常价差检测（优先识别正式 bid_price/ask_price，严格仅使用 decision_time 之前可见的历史样本）。"""
        ct = require_utc(current_time, "current_time")
        dt = require_utc(decision_time, "decision_time")
        cur = _require_nonneg_dec(current_spread, "current_spread")
        eff_min_samples = self.min_spread_samples if min_samples is None else min_samples

        ex = exchange.strip().lower()
        mt = market_type.strip().lower()
        sym = symbol.strip().upper()
        eligible_spreads: list[Decimal] = []
        for s in historical_samples:
            if s.get("exchange") is not None and str(s["exchange"]).strip().lower() != ex:
                continue
            if s.get("market_type") is not None and str(s["market_type"]).strip().lower() != mt:
                continue
            if s.get("symbol") is not None and str(s["symbol"]).strip().upper() != sym:
                continue
            if require_explicit_times and (s.get("available_time") is None or s.get("received_time") is None):
                continue
            ev_t = _parse_utc(s["event_time"], "event_time")
            av_t = _parse_utc(s.get("available_time", ev_t), "available_time")
            rx_t = _parse_utc(s.get("received_time", av_t), "received_time")
            if ev_t < ct and av_t <= dt and rx_t <= dt:
                val: Decimal | None = None
                if s.get("spread_bps") is not None:
                    val = _to_dec(s["spread_bps"])
                elif s.get("bid_price") is not None and s.get("ask_price") is not None:
                    val = compute_spread_bps(s["bid_price"], s["ask_price"])
                elif s.get("bid") is not None and s.get("ask") is not None:
                    val = compute_spread_bps(s["bid"], s["ask"])
                elif s.get("spread") is not None:
                    raise DataContractError(
                        "P26-P1-01: 禁止将裸绝对 spread（ask-bid）直接混入 bps 基准；请提供 spread_bps、bid_price/ask_price 或 bid/ask"
                    )
                if val is not None and val.is_finite() and val > Decimal("0"):
                    eligible_spreads.append(val)

        if len(eligible_spreads) < eff_min_samples:
            return DataAnomalyEvent(
                anomaly_type=AnomalyType.ABNORMAL_SPREAD,
                severity=AnomalySeverity.WARNING,
                exchange=exchange, market_type=market_type, symbol=symbol,
                data_type="spread", timeframe="snapshot",
                event_time=ct, detected_at=dt,
                details=f"价差基准样本不足 ({len(eligible_spreads)} < {eff_min_samples})，保守标记异常待审查",
                metric_value=cur,
            )
        base = Decimal(str(median(eligible_spreads)))
        limit = base * self.abnormal_spread_multiplier
        if cur > limit:
            return DataAnomalyEvent(
                anomaly_type=AnomalyType.ABNORMAL_SPREAD,
                severity=AnomalySeverity.CRITICAL,
                exchange=exchange, market_type=market_type, symbol=symbol,
                data_type="spread", timeframe="snapshot",
                event_time=ct, detected_at=dt,
                details=f"当前价差 {cur} 超过基准 {base} 的 {self.abnormal_spread_multiplier} 倍 (阈值 {limit})",
                metric_value=cur, threshold=limit,
            )
        return None

    def evaluate_series(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
        window_start: datetime,
        window_end: datetime,
        records: Sequence[Mapping[str, Any]],
        evaluated_at: datetime | None = None,
        decision_time: datetime | None = None,
        research_as_of: datetime | None = None,
        data_cutoff: datetime | None = None,
        query_mode: str | None = None,
        trusted_data_zone: str | None = None,
    ) -> DataQualityReport:
        ws = require_utc(window_start, "window_start")
        we = require_utc(window_end, "window_end")
        if we <= ws:
            raise DataContractError("PHASE 2.6: window_end 必须严格晚于 window_start")
        ev_at = require_utc(evaluated_at, "evaluated_at") if evaluated_at is not None else datetime.now(timezone.utc)
        dt_cut = require_utc(decision_time, "decision_time") if decision_time is not None else ev_at
        ra_cut = require_utc(research_as_of, "research_as_of") if research_as_of is not None else None
        dc_cut = require_utc(data_cutoff, "data_cutoff") if data_cutoff is not None else None

        eff_cutoff = dt_cut
        if ra_cut is not None:
            eff_cutoff = min(eff_cutoff, ra_cut)
        if dc_cut is not None:
            eff_cutoff = min(eff_cutoff, dc_cut)

        ex = exchange.strip().lower()
        mt = market_type.strip().lower()
        sym = symbol.strip().upper()
        dt_name = data_type.strip().lower()
        tf = timeframe.strip()

        anomalies: list[DataAnomalyEvent] = []
        tf_sec = TIMEFRAME_SECONDS.get(tf)

        # P26-P0-03: 区分 theoretical_slots / due_slots / pending_slots
        theoretical_list: list[datetime] = []
        due_list: list[datetime] = []
        pending_list: list[datetime] = []
        if tf_sec is not None:
            step = timedelta(seconds=tf_sec)
            grace = timedelta(seconds=float(self.receive_grace_seconds))
            ws_epoch_us = int(ws.timestamp() * 1_000_000)
            tf_us = tf_sec * 1_000_000
            rem = ws_epoch_us % tf_us
            cur = ws if rem == 0 else datetime.fromtimestamp((ws_epoch_us + (tf_us - rem)) / 1_000_000, tz=timezone.utc)
            while cur < we:
                theoretical_list.append(cur)
                # SETTLED Funding 在结算时刻 cur 即应到（不得延迟 cur + 8h 才检查缺失）
                due_at = (cur + grace) if dt_name == "funding_rate" else (cur + step + grace)
                if due_at <= eff_cutoff:
                    due_list.append(cur)
                else:
                    pending_list.append(cur)
                cur += step
        due_set = set(due_list)

        # 筛选时间窗内且满足身份与可见性截止的记录
        in_window: list[tuple[datetime, str, Mapping[str, Any]]] = []
        for rec in records:
            et = _parse_utc(rec["event_time"], "event_time")
            if not (ws <= et < we):
                continue
            # P26-P0-04: 身份一致性校验
            r_ex = str(rec.get("exchange", ex)).strip().lower()
            r_mt = str(rec.get("market_type", mt)).strip().lower()
            r_sym = str(rec.get("symbol", sym)).strip().upper()
            r_dt = str(rec.get("data_type", dt_name)).strip().lower()
            r_tf = str(rec.get("timeframe", tf)).strip()
            if (r_ex, r_mt, r_sym, r_dt, r_tf) != (ex, mt, sym, dt_name, tf):
                anomalies.append(DataAnomalyEvent(
                    anomaly_type=AnomalyType.IDENTITY_MISMATCH,
                    severity=AnomalySeverity.CRITICAL,
                    exchange=ex, market_type=mt, symbol=sym, data_type=dt_name, timeframe=tf,
                    event_time=et, detected_at=ev_at,
                    details=f"记录身份 ({r_ex},{r_mt},{r_sym},{r_dt},{r_tf}) 与目标分区不一致",
                ))
                continue
            # P26-P0-04: Funding INDICATIVE 与 SETTLED 按子类型隔离
            subtype = str(rec.get("rate_kind") or "").strip().upper() if dt_name == "funding_rate" else ""
            in_window.append((et, subtype, rec))

        by_key: dict[tuple[datetime, str], list[Mapping[str, Any]]] = {}
        for et, subtype, rec in in_window:
            by_key.setdefault((et, subtype), []).append(rec)

        duplicate_count = 0
        revision_count = 0
        late_count = 0

        for (et, subtype) in sorted(by_key.keys()):
            group = by_key[(et, subtype)]

            # 1. UTC 时间桶对齐检查
            if tf_sec is not None:
                et_us = int(et.timestamp() * 1_000_000)
                if et_us % (tf_sec * 1_000_000) != 0:
                    anomalies.append(DataAnomalyEvent(
                        anomaly_type=AnomalyType.TIMESTAMP_MISALIGNED,
                        severity=AnomalySeverity.CRITICAL,
                        exchange=ex, market_type=mt, symbol=sym, data_type=dt_name, timeframe=tf,
                        event_time=et, detected_at=ev_at,
                        details=f"event_time {et.isoformat()} 未对齐标准 UTC {tf} 周期桶",
                    ))

            # 2. P26-P1-02: 精准分离重复、修订与同版本异值冲突（数值版本排序）
            if len(group) > 1:
                seen_pairs: set[tuple[int, str]] = set()
                by_ver: dict[int, set[str]] = {}
                for r in group:
                    vnum = parse_data_version_num(str(r.get("data_version") or "v1"))
                    ch = str(r.get("content_hash") or r.get("revision_id") or "")
                    if (vnum, ch) in seen_pairs:
                        duplicate_count += 1
                        anomalies.append(DataAnomalyEvent(
                            anomaly_type=AnomalyType.DUPLICATE_EVENT,
                            severity=AnomalySeverity.WARNING,
                            exchange=ex, market_type=mt, symbol=sym, data_type=dt_name, timeframe=tf,
                            event_time=et, detected_at=ev_at,
                            details=f"时间槽 {et.isoformat()} ({subtype or dt_name}) 检测到重复记录 v{vnum} (第 {duplicate_count} 次)",
                            metric_value=Decimal("1"),
                        ))
                    else:
                        seen_pairs.add((vnum, ch))
                        existing_chs = by_ver.setdefault(vnum, set())
                        if existing_chs and ch not in existing_chs:
                            anomalies.append(DataAnomalyEvent(
                                anomaly_type=AnomalyType.CONFLICTING_VERSION,
                                severity=AnomalySeverity.CRITICAL,
                                exchange=ex, market_type=mt, symbol=sym, data_type=dt_name, timeframe=tf,
                                event_time=et, detected_at=ev_at,
                                details=f"时间槽 {et.isoformat()} 相同版本 v{vnum} 存在不同内容冲突",
                            ))
                        existing_chs.add(ch)
                if len(by_ver) > 1:
                    revs = len(by_ver) - 1
                    revision_count += revs
                    anomalies.append(DataAnomalyEvent(
                        anomaly_type=AnomalyType.REVISION_DETECTED,
                        severity=AnomalySeverity.WARNING,
                        exchange=ex, market_type=mt, symbol=sym, data_type=dt_name, timeframe=tf,
                        event_time=et, detected_at=ev_at,
                        details=f"时间槽 {et.isoformat()} ({subtype or dt_name}) 检测到 {revs} 次业务修订 ({sorted(by_ver.keys())})",
                        metric_value=Decimal(revs),
                    ))

            # 3. 迟到检查
            for r in group:
                rx_raw = r.get("received_time")
                if rx_raw is not None:
                    rx_dt = _parse_utc(rx_raw, "received_time")
                    ref_raw = r.get("close_time") or r.get("available_time") or et
                    ref_dt = _parse_utc(ref_raw, "reference_time")
                    lat = Decimal(str((rx_dt - ref_dt).total_seconds()))
                    if lat > self.max_latency_seconds:
                        late_count += 1
                        anomalies.append(DataAnomalyEvent(
                            anomaly_type=AnomalyType.LATE_ARRIVAL,
                            severity=AnomalySeverity.WARNING,
                            exchange=ex, market_type=mt, symbol=sym, data_type=dt_name, timeframe=tf,
                            event_time=et, detected_at=ev_at,
                            details=f"记录延迟 {lat}s 超过阈值 {self.max_latency_seconds}s",
                            metric_value=lat, threshold=self.max_latency_seconds,
                        ))

        # 4. 缺失槽位检查：Funding 仅 SETTLED 可满足结算覆盖，INDICATIVE 不得替代 SETTLED
        if dt_name == "funding_rate":
            observed_times = {et for (et, sub) in by_key.keys() if sub == "SETTLED"}
        else:
            observed_times = {et for (et, _) in by_key.keys()}
        missing_times = sorted(due_set - observed_times)
        for mt_dt in missing_times:
            anomalies.append(DataAnomalyEvent(
                anomaly_type=AnomalyType.MISSING_SLOT,
                severity=AnomalySeverity.WARNING,
                exchange=ex, market_type=mt, symbol=sym, data_type=dt_name, timeframe=tf,
                event_time=mt_dt, detected_at=ev_at,
                details=f"缺失已到期时间槽 {mt_dt.isoformat()}",
            ))

        # 5. OHLC 完整性、价格跳变、负值/非法值、连续零成交量（P26-P1-02: 跨缺口重置零成交量与跳过单根跳价）
        prev_time: datetime | None = None
        prev_close: Decimal | None = None
        consec_zero_vol = 0
        expected_step = timedelta(seconds=tf_sec) if tf_sec is not None else None

        # P26-P1-02: 一次性构建 O(N) 时间索引，消除嵌套扫描 O(N^2)
        by_et: dict[datetime, list[Mapping[str, Any]]] = {}
        for (k_et, _), grp in by_key.items():
            by_et.setdefault(k_et, []).extend(grp)
        unique_ets = sorted(by_et.keys())
        for et in unique_ets:
            is_contiguous = expected_step is not None and prev_time is not None and (et - prev_time == expected_step)
            if not is_contiguous:
                consec_zero_vol = 0
                prev_close = None

            slot_recs = by_et[et]
            rec = sorted(slot_recs, key=lambda r: parse_data_version_num(str(r.get("data_version") or "v1")))[-1]

            if dt_name in {"ohlcv", "mark_price", "index_price"} and tf != "snapshot":
                o, h, l, c = _to_dec(rec.get("open")), _to_dec(rec.get("high")), _to_dec(rec.get("low")), _to_dec(rec.get("close"))
                if None in (o, h, l, c) or any(not x.is_finite() or x <= Decimal("0") for x in (o, h, l, c) if x is not None):
                    anomalies.append(DataAnomalyEvent(
                        anomaly_type=AnomalyType.OHLC_INTEGRITY, severity=AnomalySeverity.CRITICAL,
                        exchange=ex, market_type=mt, symbol=sym, data_type=dt_name, timeframe=tf,
                        event_time=et, detected_at=ev_at,
                        details=f"OHLC 缺失或非正/非有限值: o={o}, h={h}, l={l}, c={c}",
                    ))
                else:
                    assert o is not None and h is not None and l is not None and c is not None
                    if h < max(o, c) or l > min(o, c) or h < l:
                        anomalies.append(DataAnomalyEvent(
                            anomaly_type=AnomalyType.OHLC_INTEGRITY, severity=AnomalySeverity.CRITICAL,
                            exchange=ex, market_type=mt, symbol=sym, data_type=dt_name, timeframe=tf,
                            event_time=et, detected_at=ev_at,
                            details=f"OHLC 高低关系非法: o={o}, h={h}, l={l}, c={c}",
                        ))
                    if is_contiguous and prev_close is not None and prev_close > Decimal("0"):
                        jump = abs(c - prev_close) / prev_close
                        if jump > self.max_jump_ratio:
                            sev = AnomalySeverity.CRITICAL if jump > self.max_jump_ratio * Decimal("2") else AnomalySeverity.WARNING
                            anomalies.append(DataAnomalyEvent(
                                anomaly_type=AnomalyType.PRICE_JUMP, severity=sev,
                                exchange=ex, market_type=mt, symbol=sym, data_type=dt_name, timeframe=tf,
                                event_time=et, detected_at=ev_at,
                                details=f"相邻 K 线收盘跳变比率 {jump:.6f} 超过阈值 {self.max_jump_ratio}",
                                metric_value=jump, threshold=self.max_jump_ratio,
                            ))
                    prev_close = c

            if dt_name == "ohlcv":
                vol = _to_dec(rec.get("volume"))
                if vol is None or not vol.is_finite() or vol < Decimal("0"):
                    anomalies.append(DataAnomalyEvent(
                        anomaly_type=AnomalyType.NEGATIVE_OR_INVALID_VALUE, severity=AnomalySeverity.CRITICAL,
                        exchange=ex, market_type=mt, symbol=sym, data_type=dt_name, timeframe=tf,
                        event_time=et, detected_at=ev_at,
                        details=f"成交量非法: {rec.get('volume')!r}",
                    ))
                elif vol == Decimal("0"):
                    consec_zero_vol += 1
                    if consec_zero_vol >= self.max_consecutive_zero_vol:
                        anomalies.append(DataAnomalyEvent(
                            anomaly_type=AnomalyType.ZERO_VOLUME_STALE, severity=AnomalySeverity.WARNING,
                            exchange=ex, market_type=mt, symbol=sym, data_type=dt_name, timeframe=tf,
                            event_time=et, detected_at=ev_at,
                            details=f"连续 {consec_zero_vol} 根 K 线成交量为 0（疑似停滞/无流动性）",
                            metric_value=Decimal(consec_zero_vol), threshold=Decimal(self.max_consecutive_zero_vol),
                        ))
                else:
                    consec_zero_vol = 0

            if dt_name == "open_interest":
                oi = _to_dec(rec.get("open_interest"))
                if oi is None or not oi.is_finite() or oi < Decimal("0"):
                    anomalies.append(DataAnomalyEvent(
                        anomaly_type=AnomalyType.NEGATIVE_OR_INVALID_VALUE, severity=AnomalySeverity.CRITICAL,
                        exchange=ex, market_type=mt, symbol=sym, data_type=dt_name, timeframe=tf,
                        event_time=et, detected_at=ev_at,
                        details=f"Open Interest 非法: {rec.get('open_interest')!r}",
                    ))

            prev_time = et

        theoretical_count = len(theoretical_list)
        due_count = len(due_list)
        pending_count = len(pending_list)
        observed_count = len(observed_times & due_set) if due_count > 0 else len(observed_times)
        missing_count = len(missing_times)
        completeness: Decimal | None = (
            (Decimal(observed_count) / Decimal(due_count)) if due_count > 0 else None
        )

        critical_count = sum(1 for a in anomalies if a.severity == AnomalySeverity.CRITICAL)
        warning_count = sum(1 for a in anomalies if a.severity == AnomalySeverity.WARNING)

        if not in_window and due_count == 0:
            status = DataQualityStatus.NO_DATA
        elif critical_count > 0 or (completeness is not None and completeness < self.min_healthy_completeness):
            status = DataQualityStatus.UNHEALTHY
        elif warning_count > 0 or missing_count > 0:
            status = DataQualityStatus.DEGRADED
        else:
            status = DataQualityStatus.HEALTHY

        # P26-P1-02: Funding 在未接入可信适用周期规则证据前，保守标为 COVERAGE_UNVERIFIED（保留诊断完整率）
        cov_verified = dt_name != "funding_rate"
        cov_status = "VERIFIED" if cov_verified else "COVERAGE_UNVERIFIED"
        return DataQualityReport(
            exchange=ex, market_type=mt, symbol=sym, data_type=dt_name, timeframe=tf,
            window_start=ws, window_end=we, evaluated_at=ev_at, status=status,
            expected_slots=due_count, observed_slots=observed_count, missing_slots=missing_count,
            duplicate_count=duplicate_count, late_count=late_count, revision_count=revision_count,
            critical_count=critical_count, warning_count=warning_count, completeness_ratio=completeness,
            anomalies=tuple(anomalies),
            theoretical_slots=theoretical_count, due_slots=due_count, pending_slots=pending_count,
            detector_version=DETECTOR_VERSION,
            decision_time=dt_cut, research_as_of=ra_cut, data_cutoff=dc_cut, effective_cutoff=eff_cutoff,
            query_mode=query_mode, trusted_data_zone=trusted_data_zone,
            threshold_policy_digest=self.threshold_policy_digest(),
            coverage_status=cov_status,
            coverage_verified=cov_verified,
        )

    def evaluate_realtime_snapshot(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        last_event_time: datetime,
        last_heartbeat_time: datetime,
        current_spread_bps: Decimal,
        historical_samples: Sequence[Mapping[str, Any]],
        now: datetime,
        data_type: str = "orderbook_snapshot",
        min_samples: int | None = None,
        quality_store: Any | None = None,
    ) -> DataQualityReport:
        """P26-P1-01/02: 手工/离线实时快照诊断入口（严禁无条件宣称 LIVE_OBSERVATION）。"""
        now_dt = require_utc(now, "now")
        ex = exchange.strip().lower()
        mt = market_type.strip().lower()
        sym = symbol.strip().upper()
        anomalies: list[DataAnomalyEvent] = []

        fresh_anom = self.check_realtime_freshness(
            exchange=ex, market_type=mt, symbol=sym, data_type=data_type,
            last_event_time=last_event_time, now=now_dt,
        )
        if fresh_anom is not None:
            anomalies.append(fresh_anom)

        hb_anom = self.check_heartbeat(
            exchange=ex, market_type=mt,
            last_heartbeat_time=last_heartbeat_time, now=now_dt,
        )
        if hb_anom is not None:
            anomalies.append(hb_anom)

        spread_anom = self.check_spread_anomaly(
            exchange=ex, market_type=mt, symbol=sym,
            current_spread=current_spread_bps, current_time=now_dt,
            historical_samples=historical_samples, decision_time=now_dt,
            min_samples=min_samples,
        )
        if spread_anom is not None:
            anomalies.append(spread_anom)

        critical_count = sum(1 for a in anomalies if a.severity == AnomalySeverity.CRITICAL)
        warning_count = sum(1 for a in anomalies if a.severity == AnomalySeverity.WARNING)
        if critical_count > 0:
            status = DataQualityStatus.UNHEALTHY
        elif warning_count > 0:
            status = DataQualityStatus.DEGRADED
        else:
            status = DataQualityStatus.HEALTHY

        ws = min(require_utc(last_event_time, "last_event_time"), require_utc(last_heartbeat_time, "last_heartbeat_time"), now_dt - timedelta(seconds=1))
        report = DataQualityReport(
            exchange=ex, market_type=mt, symbol=sym, data_type=data_type, timeframe="snapshot",
            window_start=ws, window_end=now_dt, evaluated_at=now_dt, status=status,
            expected_slots=1, observed_slots=1, missing_slots=0,
            duplicate_count=0, late_count=0, revision_count=0,
            critical_count=critical_count, warning_count=warning_count,
            completeness_ratio=Decimal("1"),
            anomalies=tuple(anomalies),
            theoretical_slots=1, due_slots=1, pending_slots=0,
            detector_version=DETECTOR_VERSION,
            decision_time=now_dt, effective_cutoff=now_dt,
            query_mode="OFFLINE_REALTIME_DIAGNOSTIC",
            trusted_data_zone="UNVERIFIED_DIAGNOSTIC",
            threshold_policy_digest=self.threshold_policy_digest(),
            coverage_status="VERIFIED",
            coverage_verified=True,
        )
        if quality_store is not None:
            quality_store.record_report(report)
        return report

    def evaluate_realtime_spread_from_store(
        self,
        store: Any,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        now: datetime,
        last_heartbeat_time: datetime,
        actor_role: ActorRole,
        timeframe: str = "1m",
        quality_store: Any | None = None,
    ) -> DataQualityReport:
        """R5 P26-P1-01: 正式受控 Spread 实时质量入口（从可信存储读取 SpreadSnapshotRecord 并解析真实 trusted_data_zone）。"""
        from data.storage.duckdb_store import PITQueryMode

        now_dt = require_utc(now, "now")
        ex = exchange.strip().lower()
        mt = market_type.strip().lower()
        sym = symbol.strip().upper()
        baseline_start = now_dt - timedelta(seconds=self.spread_baseline_lookback_seconds)
        rows = store.query_point_in_time(
            exchange=ex,
            market_type=mt,
            symbol=sym,
            data_type="spread",
            timeframe=timeframe,
            decision_time=now_dt,
            start_time=baseline_start,
            actor_role=actor_role,
            query_mode=PITQueryMode.OBSERVED_AS_OF,
        )
        trusted_zone_enum = store.resolve_trusted_zone(
            exchange=ex,
            market_type=mt,
            symbol=sym,
            data_type="spread",
            timeframe=timeframe,
        )
        if not rows:
            raise DataContractError("P26-P1-01: 正式 Spread 实时评估缺少可用 PIT 样本")
        latest = rows[-1]
        hist = rows[:-1]
        last_ev_t = _parse_utc(latest["event_time"], "event_time")
        cur_bps = compute_spread_bps(latest["bid_price"], latest["ask_price"])
        anomalies: list[DataAnomalyEvent] = []

        fresh_anom = self.check_realtime_freshness(
            exchange=ex, market_type=mt, symbol=sym, data_type="spread",
            last_event_time=last_ev_t, now=now_dt,
        )
        if fresh_anom is not None:
            anomalies.append(fresh_anom)
        hb_anom = self.check_heartbeat(
            exchange=ex, market_type=mt,
            last_heartbeat_time=last_heartbeat_time, now=now_dt,
        )
        if hb_anom is not None:
            anomalies.append(hb_anom)
        spread_anom = self.check_spread_anomaly(
            exchange=ex, market_type=mt, symbol=sym,
            current_spread=cur_bps, current_time=last_ev_t,
            historical_samples=hist, decision_time=now_dt,
            min_samples=self.min_spread_samples,
            require_explicit_times=True,
        )
        if spread_anom is not None:
            anomalies.append(spread_anom)

        critical_count = sum(1 for a in anomalies if a.severity == AnomalySeverity.CRITICAL)
        warning_count = sum(1 for a in anomalies if a.severity == AnomalySeverity.WARNING)
        if critical_count > 0:
            status = DataQualityStatus.UNHEALTHY
        elif warning_count > 0:
            status = DataQualityStatus.DEGRADED
        else:
            status = DataQualityStatus.HEALTHY
        ws = min(last_ev_t, require_utc(last_heartbeat_time, "last_heartbeat_time"), now_dt - timedelta(seconds=1))
        report = DataQualityReport(
            exchange=ex, market_type=mt, symbol=sym, data_type="spread", timeframe=timeframe,
            window_start=ws, window_end=now_dt, evaluated_at=now_dt, status=status,
            expected_slots=1, observed_slots=1, missing_slots=0,
            duplicate_count=0, late_count=0, revision_count=0,
            critical_count=critical_count, warning_count=warning_count,
            completeness_ratio=Decimal("1"),
            anomalies=tuple(anomalies),
            theoretical_slots=1, due_slots=1, pending_slots=0,
            detector_version=DETECTOR_VERSION,
            decision_time=now_dt, effective_cutoff=now_dt,
            query_mode=PITQueryMode.OBSERVED_AS_OF.value,
            trusted_data_zone=trusted_zone_enum.value,
            threshold_policy_digest=self.threshold_policy_digest(),
            coverage_status="VERIFIED",
            coverage_verified=True,
        )
        if quality_store is not None:
            quality_store.record_report(report)
        return report

    def evaluate_partition_from_store(
        self,
        store: Any,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
        window_start: datetime,
        window_end: datetime,
        decision_time: datetime,
        actor_role: ActorRole,
        research_as_of: datetime | None = None,
        data_cutoff: datetime | None = None,
        query_mode: Any = None,
        quality_store: Any | None = None,
        evaluated_at: datetime | None = None,
    ) -> DataQualityReport:
        """P26-P0-02/03/04: 显式 actor_role（无隐式 SYSTEM_CORE 默认），透传双截止并可选原子持久化。"""
        from data.storage.duckdb_store import PITQueryMode

        mode = query_mode if query_mode is not None else PITQueryMode.OBSERVED_AS_OF
        # P26-P0-02: 使用受控全历史质量审计证据视图（不修改 query_point_in_time 策略 PIT 语义），并透传有界窗口
        rows = store.query_quality_evidence_as_of(
            exchange=exchange,
            market_type=market_type,
            symbol=symbol,
            data_type=data_type,
            timeframe=timeframe,
            decision_time=decision_time,
            research_as_of=research_as_of,
            data_cutoff=data_cutoff,
            start_time=window_start,
            end_time=window_end,
            actor_role=actor_role,
            query_mode=mode,
        )
        # P26-P1-02: 从正式受信任资源注册表解析可信区域与查询模式，严禁外部字符串伪造
        trusted_zone_enum = store.resolve_trusted_zone(
            exchange=exchange,
            market_type=market_type,
            symbol=symbol,
            data_type=data_type,
            timeframe=timeframe,
        )
        # P26-P1-02: 实际执行时间 evaluated_at 默认使用真实 utc_now，与历史 decision_time 分离
        actual_eval_at = evaluated_at if evaluated_at is not None else datetime.now(timezone.utc)
        ev_digest = compute_quality_input_evidence_digest(
            rows,
            exchange=exchange,
            market_type=market_type,
            symbol=symbol,
            data_type=data_type,
            timeframe=timeframe,
            origin_type="EXCHANGE_NATIVE",
            query_mode=mode.value,
        )
        report = self.evaluate_series(
            exchange=exchange,
            market_type=market_type,
            symbol=symbol,
            data_type=data_type,
            timeframe=timeframe,
            window_start=window_start,
            window_end=window_end,
            records=rows,
            evaluated_at=actual_eval_at,
            decision_time=decision_time,
            research_as_of=research_as_of,
            data_cutoff=data_cutoff,
            query_mode=mode.value,
            trusted_data_zone=trusted_zone_enum.value,
        )
        from dataclasses import replace

        report = replace(report, input_evidence_digest=ev_digest)
        if quality_store is not None:
            quality_store.record_report(report)
        return report
