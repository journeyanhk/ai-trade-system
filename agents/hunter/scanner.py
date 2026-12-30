"""PHASE 3 Market Hunter 确定性异常扫描器（仅读取 ReadOnlyResearchDataView，严禁未来数据）。"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any

from agents.hunter.models import AnomalySignal


def _make_signal_id(symbol: str, anomaly_type: str, event_time: datetime, revision_id: str) -> str:
    raw = f"{symbol}|{anomaly_type}|{event_time.isoformat()}|{revision_id}".encode("utf-8")
    return "sig_" + hashlib.sha256(raw).hexdigest()[:16]


@dataclass(frozen=True)
class HunterScanThresholds:
    price_jump_ratio: Decimal = Decimal("0.03")        # 3% 单根涨跌幅
    volume_surge_multiple: Decimal = Decimal("3.0")    # 3x 前序均量
    funding_abs_threshold: Decimal = Decimal("0.0005") # 5 bps 资金费率绝对值
    min_volume_baseline_bars: int = 2


@dataclass(frozen=True)
class HunterScanResult:
    dataset_version_id: str
    manifest_digest: str
    scanned_symbols: tuple[str, ...]
    signals: tuple[AnomalySignal, ...]
    skipped_reasons: tuple[str, ...]


class DeterministicAnomalyScanner:
    """严格只读确定性异常检测器：缺失值显式记录 skipped_reasons，绝不静默填 0。"""

    def __init__(self, thresholds: HunterScanThresholds | None = None) -> None:
        self.thresholds = thresholds or HunterScanThresholds()

    def scan(
        self,
        readonly_view: Any,
        *,
        dataset_version_id: str,
        decision_time: datetime,
        timeframe: str = "1h",
        funding_timeframe: str = "8h",
        universe_as_of_time: datetime | None = None,
    ) -> HunterScanResult:
        summary = readonly_view.get_dataset_summary(dataset_version_id)
        manifest_digest = str(summary["manifest_digest"])
        skipped: list[str] = []
        signals: list[AnomalySignal] = []

        if summary.get("asset_universe_version_id"):
            entries = readonly_view.query_bound_universe_as_of(
                dataset_version_id=dataset_version_id,
                as_of_time=universe_as_of_time or decision_time,
                decision_time=decision_time,
            )
            symbols = tuple(sorted({e.symbol for e in entries if e.eligibility_status == "ELIGIBLE"}))
        else:
            all_rows = readonly_view.query_dataset_as_of(
                dataset_version_id=dataset_version_id,
                decision_time=decision_time,
                data_type="ohlcv",
                timeframe=timeframe,
            )
            symbols = tuple(sorted({str(r["symbol"]).upper() for r in all_rows}))

        for sym in symbols:
            ohlcv_rows = readonly_view.query_dataset_as_of(
                dataset_version_id=dataset_version_id,
                decision_time=decision_time,
                symbol=sym,
                data_type="ohlcv",
                timeframe=timeframe,
            )
            ohlcv_rows = sorted(ohlcv_rows, key=lambda r: r["event_time"])
            if len(ohlcv_rows) < 2:
                skipped.append(f"{sym}:ohlcv_insufficient_bars({len(ohlcv_rows)})")
            else:
                prev_bar = ohlcv_rows[-2]
                cur_bar = ohlcv_rows[-1]
                prev_close = Decimal(str(prev_bar["close"])) if prev_bar.get("close") is not None else None
                cur_close = Decimal(str(cur_bar["close"])) if cur_bar.get("close") is not None else None
                if prev_close is None or cur_close is None or prev_close <= Decimal("0"):
                    skipped.append(f"{sym}:price_jump_missing_or_invalid_close")
                else:
                    ret_abs = abs(cur_close - prev_close) / prev_close
                    if ret_abs >= self.thresholds.price_jump_ratio:
                        signals.append(
                            AnomalySignal(
                                signal_id=_make_signal_id(sym, "PRICE_JUMP", cur_bar["event_time"], str(cur_bar["revision_id"])),
                                symbol=sym,
                                market_type=str(cur_bar.get("market_type") or "perp"),
                                timeframe=timeframe,
                                anomaly_type="PRICE_JUMP",
                                event_time=cur_bar["event_time"],
                                metric_value=ret_abs,
                                threshold=self.thresholds.price_jump_ratio,
                                baseline_value=prev_close,
                                revision_id=str(cur_bar["revision_id"]),
                                content_hash=str(cur_bar["content_hash"]),
                                details=f"close {prev_close} -> {cur_close} (abs_ret={ret_abs:.6f})",
                            )
                        )

                prior = ohlcv_rows[:-1]
                if len(prior) < self.thresholds.min_volume_baseline_bars:
                    skipped.append(f"{sym}:volume_baseline_insufficient({len(prior)})")
                else:
                    cur_vol = Decimal(str(cur_bar["volume"])) if cur_bar.get("volume") is not None else None
                    prior_vols = [Decimal(str(r["volume"])) for r in prior if r.get("volume") is not None]
                    if cur_vol is None or len(prior_vols) < len(prior):
                        skipped.append(f"{sym}:volume_missing")
                    else:
                        avg_vol = sum(prior_vols, Decimal("0")) / Decimal(len(prior_vols))
                        if avg_vol <= Decimal("0"):
                            skipped.append(f"{sym}:volume_baseline_zero")
                        else:
                            mult = cur_vol / avg_vol
                            if mult >= self.thresholds.volume_surge_multiple:
                                signals.append(
                                    AnomalySignal(
                                        signal_id=_make_signal_id(sym, "VOLUME_SURGE", cur_bar["event_time"], str(cur_bar["revision_id"])),
                                        symbol=sym,
                                        market_type=str(cur_bar.get("market_type") or "perp"),
                                        timeframe=timeframe,
                                        anomaly_type="VOLUME_SURGE",
                                        event_time=cur_bar["event_time"],
                                        metric_value=mult,
                                        threshold=self.thresholds.volume_surge_multiple,
                                        baseline_value=avg_vol,
                                        revision_id=str(cur_bar["revision_id"]),
                                        content_hash=str(cur_bar["content_hash"]),
                                        details=f"volume {cur_vol} vs avg {avg_vol} (mult={mult:.4f})",
                                    )
                                )

            # Funding Rate 极端值检测（仅使用 SETTLED 结算值）
            funding_rows = readonly_view.query_dataset_as_of(
                dataset_version_id=dataset_version_id,
                decision_time=decision_time,
                symbol=sym,
                data_type="funding_rate",
                timeframe=funding_timeframe,
            )
            settled = [r for r in funding_rows if str(r.get("rate_kind") or "").upper() == "SETTLED"]
            if settled:
                latest_f = sorted(settled, key=lambda r: r["event_time"])[-1]
                rate_val = Decimal(str(latest_f["funding_rate"])) if latest_f.get("funding_rate") is not None else None
                if rate_val is None:
                    skipped.append(f"{sym}:funding_rate_missing")
                elif abs(rate_val) >= self.thresholds.funding_abs_threshold:
                    signals.append(
                        AnomalySignal(
                            signal_id=_make_signal_id(sym, "FUNDING_EXTREME", latest_f["event_time"], str(latest_f["revision_id"])),
                            symbol=sym,
                            market_type=str(latest_f.get("market_type") or "perp"),
                            timeframe=funding_timeframe,
                            anomaly_type="FUNDING_EXTREME",
                            event_time=latest_f["event_time"],
                            metric_value=abs(rate_val),
                            threshold=self.thresholds.funding_abs_threshold,
                            baseline_value=None,
                            revision_id=str(latest_f["revision_id"]),
                            content_hash=str(latest_f["content_hash"]),
                            details=f"settled funding_rate={rate_val}",
                        )
                    )

        return HunterScanResult(
            dataset_version_id=dataset_version_id,
            manifest_digest=manifest_digest,
            scanned_symbols=symbols,
            signals=tuple(signals),
            skipped_reasons=tuple(skipped),
        )
