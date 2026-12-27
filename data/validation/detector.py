"""PHASE 2.6 确定性数据质量检测器（缺失、重复、迟到、修订、OHLC 异常、跳价、零成交量停滞、时钟偏移）。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Mapping, Sequence

from core.security import ActorRole
from data.contracts import DataContractError, TIMEFRAME_SECONDS
from data.validation.models import (
    AnomalySeverity,
    AnomalyType,
    DataAnomalyEvent,
    DataQualityReport,
    DataQualityStatus,
    require_utc,
)


def _to_dec(val: Any) -> Decimal | None:
    if val is None:
        return None
    try:
        d = val if isinstance(val, Decimal) else Decimal(str(val))
    except (InvalidOperation, ValueError, TypeError):
        return None
    return d


def _parse_utc(val: Any, field_name: str) -> datetime:
    if isinstance(val, datetime):
        return require_utc(val, field_name)
    if isinstance(val, str):
        dt = datetime.fromisoformat(val)
        return require_utc(dt, field_name)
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
    ) -> None:
        if max_latency_seconds < Decimal("0"):
            raise DataContractError("max_latency_seconds 必须为非负数")
        if max_jump_ratio <= Decimal("0"):
            raise DataContractError("max_jump_ratio 必须为正数")
        if max_consecutive_zero_vol < 1:
            raise DataContractError("max_consecutive_zero_vol 必须为正整数")
        if not (Decimal("0") <= min_healthy_completeness <= Decimal("1")):
            raise DataContractError("min_healthy_completeness 必须在 [0, 1] 范围内")
        self.max_latency_seconds = max_latency_seconds
        self.max_jump_ratio = max_jump_ratio
        self.max_consecutive_zero_vol = max_consecutive_zero_vol
        self.min_healthy_completeness = min_healthy_completeness
        self.max_clock_skew_seconds = max_clock_skew_seconds

    def check_clock_skew(
        self,
        *,
        exchange: str,
        market_type: str,
        offset_seconds: Decimal | float,
        detected_at: datetime,
    ) -> DataAnomalyEvent | None:
        det = require_utc(detected_at, "detected_at")
        off = abs(Decimal(str(offset_seconds)))
        if off > self.max_clock_skew_seconds:
            return DataAnomalyEvent(
                anomaly_type=AnomalyType.CLOCK_SKEW,
                severity=AnomalySeverity.CRITICAL if off > self.max_clock_skew_seconds * Decimal("2") else AnomalySeverity.WARNING,
                exchange=exchange,
                market_type=market_type,
                symbol="ALL",
                data_type="system_clock",
                timeframe="realtime",
                event_time=det,
                detected_at=det,
                details=f"交易所时钟偏移 {off}s 超过阈值 {self.max_clock_skew_seconds}s",
                metric_value=off,
                threshold=self.max_clock_skew_seconds,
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
    ) -> DataQualityReport:
        ws = require_utc(window_start, "window_start")
        we = require_utc(window_end, "window_end")
        if we <= ws:
            raise DataContractError("PHASE 2.6: window_end 必须严格晚于 window_start")
        ev_at = require_utc(evaluated_at, "evaluated_at") if evaluated_at is not None else datetime.now(timezone.utc)
        ex = exchange.strip().lower()
        mt = market_type.strip().lower()
        sym = symbol.strip().upper()
        dt_name = data_type.strip().lower()
        tf = timeframe.strip()

        anomalies: list[DataAnomalyEvent] = []
        tf_sec = TIMEFRAME_SECONDS.get(tf)

        # 生成标准 UTC 预期时间槽（仅定期周期数据；snapshot/unknown 不虚构预期槽位）
        expected_slots_list: list[datetime] = []
        if tf_sec is not None:
            step = timedelta(seconds=tf_sec)
            ws_epoch_us = int(ws.timestamp() * 1_000_000)
            tf_us = tf_sec * 1_000_000
            rem = ws_epoch_us % tf_us
            cur = ws if rem == 0 else datetime.fromtimestamp((ws_epoch_us + (tf_us - rem)) / 1_000_000, tz=timezone.utc)
            while cur < we:
                expected_slots_list.append(cur)
                cur += step
        expected_set = set(expected_slots_list)

        # 筛选时间窗内记录并按事件时间归组
        in_window: list[tuple[datetime, Mapping[str, Any]]] = []
        for rec in records:
            et = _parse_utc(rec["event_time"], "event_time")
            if ws <= et < we:
                in_window.append((et, rec))

        by_time: dict[datetime, list[Mapping[str, Any]]] = {}
        for et, rec in in_window:
            by_time.setdefault(et, []).append(rec)

        duplicate_count = 0
        revision_count = 0
        late_count = 0

        for et in sorted(by_time.keys()):
            group = by_time[et]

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

            # 2. 重复与修订检查
            if len(group) > 1:
                hashes = {str(r.get("content_hash") or r.get("revision_id") or "") for r in group}
                versions = {str(r.get("data_version") or "v1") for r in group}
                if len(hashes) > 1 or len(versions) > 1:
                    revision_count += len(group) - 1
                    anomalies.append(DataAnomalyEvent(
                        anomaly_type=AnomalyType.REVISION_DETECTED,
                        severity=AnomalySeverity.WARNING,
                        exchange=ex, market_type=mt, symbol=sym, data_type=dt_name, timeframe=tf,
                        event_time=et, detected_at=ev_at,
                        details=f"时间槽 {et.isoformat()} 检测到 {len(group)} 条多版本/内容修订 ({sorted(versions)})",
                        metric_value=Decimal(len(group)),
                    ))
                else:
                    duplicate_count += len(group) - 1
                    anomalies.append(DataAnomalyEvent(
                        anomaly_type=AnomalyType.DUPLICATE_EVENT,
                        severity=AnomalySeverity.WARNING,
                        exchange=ex, market_type=mt, symbol=sym, data_type=dt_name, timeframe=tf,
                        event_time=et, detected_at=ev_at,
                        details=f"时间槽 {et.isoformat()} 检测到 {len(group) - 1} 条重复记录",
                        metric_value=Decimal(len(group) - 1),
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
                            metric_value=lat,
                            threshold=self.max_latency_seconds,
                        ))

        # 4. 缺失槽位检查
        observed_times = set(by_time.keys())
        missing_times = sorted(expected_set - observed_times)
        for mt_dt in missing_times:
            anomalies.append(DataAnomalyEvent(
                anomaly_type=AnomalyType.MISSING_SLOT,
                severity=AnomalySeverity.WARNING,
                exchange=ex, market_type=mt, symbol=sym, data_type=dt_name, timeframe=tf,
                event_time=mt_dt, detected_at=ev_at,
                details=f"缺失预期时间槽 {mt_dt.isoformat()}",
            ))

        # 5. OHLC 完整性、价格跳变、负值/非法值、连续零成交量检查
        prev_close: Decimal | None = None
        consec_zero_vol = 0
        for et in sorted(by_time.keys()):
            # 按最新版本或最后一条检查数值健康
            rec = sorted(
                by_time[et],
                key=lambda r: int(r["data_version_num"]) if isinstance(r.get("data_version_num"), int) else 0,
            )[-1]

            if dt_name in {"ohlcv", "mark_price", "index_price"} and tf != "snapshot":
                o = _to_dec(rec.get("open"))
                h = _to_dec(rec.get("high"))
                l = _to_dec(rec.get("low"))
                c = _to_dec(rec.get("close"))
                if None in (o, h, l, c) or any(not x.is_finite() or x <= Decimal("0") for x in (o, h, l, c) if x is not None):
                    anomalies.append(DataAnomalyEvent(
                        anomaly_type=AnomalyType.OHLC_INTEGRITY,
                        severity=AnomalySeverity.CRITICAL,
                        exchange=ex, market_type=mt, symbol=sym, data_type=dt_name, timeframe=tf,
                        event_time=et, detected_at=ev_at,
                        details=f"OHLC 缺失或非正/非有限值: o={o}, h={h}, l={l}, c={c}",
                    ))
                else:
                    assert o is not None and h is not None and l is not None and c is not None
                    if h < max(o, c) or l > min(o, c) or h < l:
                        anomalies.append(DataAnomalyEvent(
                            anomaly_type=AnomalyType.OHLC_INTEGRITY,
                            severity=AnomalySeverity.CRITICAL,
                            exchange=ex, market_type=mt, symbol=sym, data_type=dt_name, timeframe=tf,
                            event_time=et, detected_at=ev_at,
                            details=f"OHLC 高低关系非法: o={o}, h={h}, l={l}, c={c}",
                        ))
                    if prev_close is not None and prev_close > Decimal("0"):
                        jump = abs(c - prev_close) / prev_close
                        if jump > self.max_jump_ratio:
                            sev = AnomalySeverity.CRITICAL if jump > self.max_jump_ratio * Decimal("2") else AnomalySeverity.WARNING
                            anomalies.append(DataAnomalyEvent(
                                anomaly_type=AnomalyType.PRICE_JUMP,
                                severity=sev,
                                exchange=ex, market_type=mt, symbol=sym, data_type=dt_name, timeframe=tf,
                                event_time=et, detected_at=ev_at,
                                details=f"收盘价跳变比率 {jump:.6f} 超过阈值 {self.max_jump_ratio}",
                                metric_value=jump,
                                threshold=self.max_jump_ratio,
                            ))
                    prev_close = c

            if dt_name == "ohlcv":
                vol = _to_dec(rec.get("volume"))
                if vol is None or not vol.is_finite() or vol < Decimal("0"):
                    anomalies.append(DataAnomalyEvent(
                        anomaly_type=AnomalyType.NEGATIVE_OR_INVALID_VALUE,
                        severity=AnomalySeverity.CRITICAL,
                        exchange=ex, market_type=mt, symbol=sym, data_type=dt_name, timeframe=tf,
                        event_time=et, detected_at=ev_at,
                        details=f"成交量非法: {rec.get('volume')!r}",
                    ))
                elif vol == Decimal("0"):
                    consec_zero_vol += 1
                    if consec_zero_vol >= self.max_consecutive_zero_vol:
                        anomalies.append(DataAnomalyEvent(
                            anomaly_type=AnomalyType.ZERO_VOLUME_STALE,
                            severity=AnomalySeverity.WARNING,
                            exchange=ex, market_type=mt, symbol=sym, data_type=dt_name, timeframe=tf,
                            event_time=et, detected_at=ev_at,
                            details=f"连续 {consec_zero_vol} 根 K 线成交量为 0（疑似停滞/无流动性）",
                            metric_value=Decimal(consec_zero_vol),
                            threshold=Decimal(self.max_consecutive_zero_vol),
                        ))
                else:
                    consec_zero_vol = 0

            if dt_name == "open_interest":
                oi = _to_dec(rec.get("open_interest"))
                if oi is None or not oi.is_finite() or oi < Decimal("0"):
                    anomalies.append(DataAnomalyEvent(
                        anomaly_type=AnomalyType.NEGATIVE_OR_INVALID_VALUE,
                        severity=AnomalySeverity.CRITICAL,
                        exchange=ex, market_type=mt, symbol=sym, data_type=dt_name, timeframe=tf,
                        event_time=et, detected_at=ev_at,
                        details=f"Open Interest 非法: {rec.get('open_interest')!r}",
                    ))

        expected_count = len(expected_slots_list)
        observed_count = len(observed_times & expected_set) if expected_count > 0 else len(observed_times)
        missing_count = len(missing_times)
        completeness: Decimal | None = (
            (Decimal(observed_count) / Decimal(expected_count)) if expected_count > 0 else None
        )

        critical_count = sum(1 for a in anomalies if a.severity == AnomalySeverity.CRITICAL)
        warning_count = sum(1 for a in anomalies if a.severity == AnomalySeverity.WARNING)

        if not in_window and expected_count == 0:
            status = DataQualityStatus.NO_DATA
        elif critical_count > 0 or (completeness is not None and completeness < self.min_healthy_completeness):
            status = DataQualityStatus.UNHEALTHY
        elif warning_count > 0 or missing_count > 0:
            status = DataQualityStatus.DEGRADED
        else:
            status = DataQualityStatus.HEALTHY

        return DataQualityReport(
            exchange=ex,
            market_type=mt,
            symbol=sym,
            data_type=dt_name,
            timeframe=tf,
            window_start=ws,
            window_end=we,
            evaluated_at=ev_at,
            status=status,
            expected_slots=expected_count,
            observed_slots=observed_count,
            missing_slots=missing_count,
            duplicate_count=duplicate_count,
            late_count=late_count,
            revision_count=revision_count,
            critical_count=critical_count,
            warning_count=warning_count,
            completeness_ratio=completeness,
            anomalies=tuple(anomalies),
        )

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
        actor_role: ActorRole = ActorRole.SYSTEM_CORE,
        query_mode: Any = None,
        quality_store: Any | None = None,
    ) -> DataQualityReport:
        """从正式 DuckDBParquetStore 读取已提交记录并执行质量评估，可选原子持久化报告与异常。"""
        from data.storage.duckdb_store import PITQueryMode

        mode = query_mode if query_mode is not None else PITQueryMode.OBSERVED_AS_OF
        rows = store.query_point_in_time(
            exchange=exchange,
            market_type=market_type,
            symbol=symbol,
            data_type=data_type,
            timeframe=timeframe,
            decision_time=decision_time,
            actor_role=actor_role,
            query_mode=mode,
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
            evaluated_at=decision_time,
        )
        if quality_store is not None:
            quality_store.record_report(report)
        return report
