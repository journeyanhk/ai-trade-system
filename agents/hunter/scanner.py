"""PHASE 3 R1 Market Hunter 确定性异常扫描器（完整系列身份、连续时槽校验、禁止跨市场/跨来源混算）。"""

from __future__ import annotations

import hashlib
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any

from agents.hunter.models import AnomalySignal, canonical_sha256

DETECTOR_VERSION = "hunter_v1.1"
_TIMEFRAME_DELTAS: dict[str, timedelta] = {
    "1m": timedelta(minutes=1),
    "5m": timedelta(minutes=5),
    "15m": timedelta(minutes=15),
    "1h": timedelta(hours=1),
    "4h": timedelta(hours=4),
    "1d": timedelta(days=1),
}


def _make_signal_id(
    series_key: tuple[str, str, str, str, str, str],
    anomaly_type: str,
    event_time: datetime,
    evidence_digest: str,
) -> str:
    raw = f"{'|'.join(series_key)}|{anomaly_type}|{event_time.isoformat()}|{evidence_digest}".encode("utf-8")
    return "sig_" + hashlib.sha256(raw).hexdigest()[:16]


@dataclass(frozen=True)
class HunterScanThresholds:
    price_jump_ratio: Decimal = Decimal("0.03")        # 3% 单根涨跌幅
    volume_surge_multiple: Decimal = Decimal("3.0")    # 3x 前序均量
    funding_abs_threshold: Decimal = Decimal("0.0005") # 5 bps 资金费率绝对值
    min_volume_baseline_bars: int = 2
    supported_funding_timeframe: str = "8h"
    max_funding_age_seconds: int = 86400

    def digest(self) -> str:
        return canonical_sha256(
            {
                "price_jump_ratio": str(self.price_jump_ratio),
                "volume_surge_multiple": str(self.volume_surge_multiple),
                "funding_abs_threshold": str(self.funding_abs_threshold),
                "min_volume_baseline_bars": self.min_volume_baseline_bars,
                "supported_funding_timeframe": self.supported_funding_timeframe,
                "max_funding_age_seconds": self.max_funding_age_seconds,
            }
        )


@dataclass(frozen=True)
class HunterScanResult:
    dataset_version_id: str
    manifest_digest: str
    scanned_symbols: tuple[str, ...]
    signals: tuple[AnomalySignal, ...]
    skipped_reasons: tuple[str, ...]
    evaluated_series_count: int = 0
    series_count: int = 0
    completed_detectors_count: int = 0
    skipped_detectors_count: int = 0
    quality_rejected_count: int = 0
    coverage_status: str = "FULL"
    insufficient_data: bool = False


def _row_origin(r: dict[str, Any]) -> str:
    return str(r.get("origin_type") or "EXCHANGE_NATIVE").strip().upper()


class DeterministicAnomalyScanner:
    """严格只读确定性异常检测器：完整系列分组、连续时槽检查、缺失值显式记录 skipped_reasons。"""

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
        # MH-R2-06: 真实 PIT effective_cutoff = min(decision_time, manifest.research_as_of, manifest.data_cutoff)
        cutoff_cands = [decision_time]
        for k in ("research_as_of", "data_cutoff"):
            v = summary.get(k)
            if isinstance(v, datetime):
                cutoff_cands.append(v)
        effective_cutoff = min(cutoff_cands)
        skipped: list[str] = []
        signals: list[AnomalySignal] = []
        th_digest = self.thresholds.digest()
        tf_delta = _TIMEFRAME_DELTAS.get(timeframe)

        # P3-P0-01: 资产池资格保留完整 (exchange, market_type, symbol)
        eligible_assets: set[tuple[str, str, str]] | None = None
        if summary.get("asset_universe_version_id"):
            entries = readonly_view.query_bound_universe_as_of(
                dataset_version_id=dataset_version_id,
                as_of_time=universe_as_of_time or decision_time,
                decision_time=decision_time,
            )
            eligible_assets = {
                (e.exchange.strip().lower(), e.market_type.strip().lower(), e.symbol.strip().upper())
                for e in entries
                if e.eligibility_status == "ELIGIBLE"
            }

        all_ohlcv = readonly_view.query_dataset_as_of(
            dataset_version_id=dataset_version_id,
            decision_time=decision_time,
            data_type="ohlcv",
            timeframe=timeframe,
        )
        # P3-P0-01: 按完整系列身份 (exchange, market_type, symbol, data_type, timeframe, origin_type) 分组
        ohlcv_groups: dict[tuple[str, str, str, str, str, str], list[dict[str, Any]]] = defaultdict(list)
        for r in all_ohlcv:
            ex = str(r.get("exchange") or "binance").strip().lower()
            mt = str(r.get("market_type") or "perp").strip().lower()
            sym = str(r.get("symbol") or "").strip().upper()
            if eligible_assets is not None and (ex, mt, sym) not in eligible_assets:
                skipped.append(f"{ex}:{mt}:{sym}:universe_ineligible")
                continue
            key = (ex, mt, sym, "ohlcv", timeframe, _row_origin(r))
            ohlcv_groups[key].append(r)

        evaluated_series_keys: set[tuple[str, str, str, str, str, str]] = set()
        completed_detectors = 0
        skipped_detectors = 0
        scanned_symbols: set[str] = set()

        for skey in sorted(ohlcv_groups.keys()):
            ex, mt, sym, _, tf, origin = skey
            scanned_symbols.add(sym)
            bars = sorted(ohlcv_groups[skey], key=lambda x: x["event_time"])
            if len(bars) < 2:
                skipped.append(f"{ex}:{mt}:{sym}:{origin}:ohlcv_insufficient_bars({len(bars)})")
                skipped_detectors += 1
                continue

            prev_bar, cur_bar = bars[-2], bars[-1]
            if tf_delta is None:
                skipped.append(f"{ex}:{mt}:{sym}:{origin}:price_jump_unsupported_timeframe({tf})")
                skipped_detectors += 1
            elif prev_bar["event_time"] + tf_delta != cur_bar["event_time"]:
                skipped.append(
                    f"{ex}:{mt}:{sym}:{origin}:price_jump_slot_gap({prev_bar['event_time'].isoformat()}->{cur_bar['event_time'].isoformat()})"
                )
                skipped_detectors += 1
            else:
                prev_close = Decimal(str(prev_bar["close"])) if prev_bar.get("close") is not None else None
                cur_close = Decimal(str(cur_bar["close"])) if cur_bar.get("close") is not None else None
                if prev_close is None or cur_close is None or prev_close <= Decimal("0"):
                    skipped.append(f"{ex}:{mt}:{sym}:{origin}:price_jump_missing_or_invalid_close")
                    skipped_detectors += 1
                else:
                    completed_detectors += 1
                    evaluated_series_keys.add(skey)
                    ret_abs = abs(cur_close - prev_close) / prev_close
                    if ret_abs >= self.thresholds.price_jump_ratio:
                        src_revs = (str(prev_bar["revision_id"]), str(cur_bar["revision_id"]))
                        src_hashes = (str(prev_bar["content_hash"]), str(cur_bar["content_hash"]))
                        ev_digest = canonical_sha256(
                            {"series": skey, "type": "PRICE_JUMP", "revs": src_revs, "hashes": src_hashes, "th": th_digest}
                        )
                        signals.append(
                            AnomalySignal(
                                signal_id=_make_signal_id(skey, "PRICE_JUMP", cur_bar["event_time"], ev_digest),
                                exchange=ex,
                                market_type=mt,
                                symbol=sym,
                                data_type="ohlcv",
                                timeframe=tf,
                                origin_type=origin,
                                anomaly_type="PRICE_JUMP",
                                event_time=cur_bar["event_time"],
                                decision_time=decision_time,
                                effective_cutoff=effective_cutoff,
                                metric_value=ret_abs,
                                threshold=self.thresholds.price_jump_ratio,
                                baseline_value=prev_close,
                                baseline_window_start=prev_bar["event_time"],
                                baseline_window_end=cur_bar["event_time"],
                                baseline_sample_count=1,
                                source_revision_ids=src_revs,
                                source_content_hashes=src_hashes,
                                input_evidence_digest=ev_digest,
                                detector_version=DETECTOR_VERSION,
                                threshold_config_digest=th_digest,
                                revision_id=str(cur_bar["revision_id"]),
                                content_hash=str(cur_bar["content_hash"]),
                                details=f"close {prev_close} -> {cur_close} (abs_ret={ret_abs:.6f})",
                            )
                        )

            # 成交量异常（当前样本严禁进入自身基准，且基准窗口不得静默跨越缺失时槽）
            prior = bars[:-1]
            if len(prior) < self.thresholds.min_volume_baseline_bars:
                skipped.append(f"{ex}:{mt}:{sym}:{origin}:volume_baseline_insufficient({len(prior)})")
                skipped_detectors += 1
            elif tf_delta is None:
                skipped.append(f"{ex}:{mt}:{sym}:{origin}:volume_unsupported_timeframe({tf})")
                skipped_detectors += 1
            elif any(bars[i]["event_time"] + tf_delta != bars[i + 1]["event_time"] for i in range(len(bars) - 1)):
                skipped.append(f"{ex}:{mt}:{sym}:{origin}:volume_baseline_slot_gap")
                skipped_detectors += 1
            else:
                cur_vol = Decimal(str(cur_bar["volume"])) if cur_bar.get("volume") is not None else None
                prior_vols = [Decimal(str(r["volume"])) for r in prior if r.get("volume") is not None]
                if cur_vol is None or len(prior_vols) < len(prior):
                    skipped.append(f"{ex}:{mt}:{sym}:{origin}:volume_missing")
                    skipped_detectors += 1
                else:
                    avg_vol = sum(prior_vols, Decimal("0")) / Decimal(len(prior_vols))
                    if avg_vol <= Decimal("0"):
                        skipped.append(f"{ex}:{mt}:{sym}:{origin}:volume_baseline_zero")
                        skipped_detectors += 1
                    else:
                        completed_detectors += 1
                        evaluated_series_keys.add(skey)
                        mult = cur_vol / avg_vol
                        if mult >= self.thresholds.volume_surge_multiple:
                            src_revs = tuple(str(r["revision_id"]) for r in bars)
                            src_hashes = tuple(str(r["content_hash"]) for r in bars)
                            ev_digest = canonical_sha256(
                                {"series": skey, "type": "VOLUME_SURGE", "revs": src_revs, "hashes": src_hashes, "th": th_digest}
                            )
                            signals.append(
                                AnomalySignal(
                                    signal_id=_make_signal_id(skey, "VOLUME_SURGE", cur_bar["event_time"], ev_digest),
                                    exchange=ex,
                                    market_type=mt,
                                    symbol=sym,
                                    data_type="ohlcv",
                                    timeframe=tf,
                                    origin_type=origin,
                                    anomaly_type="VOLUME_SURGE",
                                    event_time=cur_bar["event_time"],
                                    decision_time=decision_time,
                                    effective_cutoff=effective_cutoff,
                                    metric_value=mult,
                                    threshold=self.thresholds.volume_surge_multiple,
                                    baseline_value=avg_vol,
                                    baseline_window_start=prior[0]["event_time"],
                                    baseline_window_end=prior[-1]["event_time"],
                                    baseline_sample_count=len(prior_vols),
                                    source_revision_ids=src_revs,
                                    source_content_hashes=src_hashes,
                                    input_evidence_digest=ev_digest,
                                    detector_version=DETECTOR_VERSION,
                                    threshold_config_digest=th_digest,
                                    revision_id=str(cur_bar["revision_id"]),
                                    content_hash=str(cur_bar["content_hash"]),
                                    details=f"volume {cur_vol} vs avg {avg_vol} (mult={mult:.4f})",
                                )
                            )

        # Funding Rate 极端值检测（仅支持明确配置的 8h SETTLED 记录）
        f_groups: dict[tuple[str, str, str, str, str, str], list[dict[str, Any]]] = defaultdict(list)
        if funding_timeframe != self.thresholds.supported_funding_timeframe:
            skipped.append(f"funding_unsupported_timeframe:{funding_timeframe}")
            skipped_detectors += 1
        else:
            all_funding = readonly_view.query_dataset_as_of(
                dataset_version_id=dataset_version_id,
                decision_time=decision_time,
                data_type="funding_rate",
                timeframe=funding_timeframe,
            )
            for r in all_funding:
                ex = str(r.get("exchange") or "binance").strip().lower()
                mt = str(r.get("market_type") or "perp").strip().lower()
                sym = str(r.get("symbol") or "").strip().upper()
                if eligible_assets is not None and (ex, mt, sym) not in eligible_assets:
                    continue
                if str(r.get("rate_kind") or "").upper() != "SETTLED":
                    continue
                f_groups[(ex, mt, sym, "funding_rate", funding_timeframe, _row_origin(r))].append(r)

            for skey in sorted(f_groups.keys()):
                ex, mt, sym, _, ftf, origin = skey
                scanned_symbols.add(sym)
                latest_f = sorted(f_groups[skey], key=lambda r: r["event_time"])[-1]
                rate_val = Decimal(str(latest_f["funding_rate"])) if latest_f.get("funding_rate") is not None else None
                if rate_val is None:
                    skipped.append(f"{ex}:{mt}:{sym}:{origin}:funding_rate_missing")
                    skipped_detectors += 1
                    continue
                age_seconds = (decision_time - latest_f["event_time"]).total_seconds()
                if age_seconds > self.thresholds.max_funding_age_seconds:
                    skipped.append(
                        f"{ex}:{mt}:{sym}:{origin}:funding_stale({int(age_seconds)}s>{self.thresholds.max_funding_age_seconds}s)"
                    )
                    skipped_detectors += 1
                    continue
                completed_detectors += 1
                evaluated_series_keys.add(skey)
                if abs(rate_val) >= self.thresholds.funding_abs_threshold:
                    src_revs = (str(latest_f["revision_id"]),)
                    src_hashes = (str(latest_f["content_hash"]),)
                    ev_digest = canonical_sha256(
                        {"series": skey, "type": "FUNDING_EXTREME", "revs": src_revs, "hashes": src_hashes, "th": th_digest}
                    )
                    signals.append(
                        AnomalySignal(
                            signal_id=_make_signal_id(skey, "FUNDING_EXTREME", latest_f["event_time"], ev_digest),
                            exchange=ex,
                            market_type=mt,
                            symbol=sym,
                            data_type="funding_rate",
                            timeframe=ftf,
                            origin_type=origin,
                            anomaly_type="FUNDING_EXTREME",
                            event_time=latest_f["event_time"],
                            decision_time=decision_time,
                            effective_cutoff=effective_cutoff,
                            metric_value=abs(rate_val),
                            threshold=self.thresholds.funding_abs_threshold,
                            baseline_value=None,
                            source_revision_ids=src_revs,
                            source_content_hashes=src_hashes,
                            input_evidence_digest=ev_digest,
                            detector_version=DETECTOR_VERSION,
                            threshold_config_digest=th_digest,
                            revision_id=str(latest_f["revision_id"]),
                            content_hash=str(latest_f["content_hash"]),
                            details=f"settled funding_rate={rate_val}",
                        )
                    )

        total_series = len(ohlcv_groups) + len(f_groups)
        if completed_detectors == 0 and not signals:
            cov_status = "INSUFFICIENT"
        elif skipped_detectors > 0:
            cov_status = "PARTIAL"
        else:
            cov_status = "FULL"
        return HunterScanResult(
            dataset_version_id=dataset_version_id,
            manifest_digest=manifest_digest,
            scanned_symbols=tuple(sorted(scanned_symbols)),
            signals=tuple(signals),
            skipped_reasons=tuple(skipped),
            evaluated_series_count=len(evaluated_series_keys),
            series_count=total_series,
            completed_detectors_count=completed_detectors,
            skipped_detectors_count=skipped_detectors,
            quality_rejected_count=0,
            coverage_status=cov_status,
            insufficient_data=(completed_detectors == 0 and not signals),
        )
