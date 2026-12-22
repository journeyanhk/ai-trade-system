"""PHASE 2.2 可重复执行的 Binance 公开行情只读探测脚本（脱敏、无密钥）。"""

from __future__ import annotations

import json
import os
import sys

from core.time_utils import utc_now
from data.collectors.binance import BinancePublicAdapter


def main() -> int:
    proxy = os.environ.get("HTTPS_PROXY") or os.environ.get("HTTP_PROXY")
    if proxy is None and os.environ.get("DISABLE_DEFAULT_PROXY") != "1":
        proxy = "http://127.0.0.1:7897"

    ad = BinancePublicAdapter(timeout_seconds=8.0, max_retries=1, proxy_url=proxy)
    report: dict = {
        "utc_request_time": utc_now().isoformat(),
        "proxy_configured": bool(proxy),
        "probes": [],
    }

    try:
        # 1. Spot OHLCV
        t0 = utc_now()
        spot_kl = ad.fetch_ohlcv(symbol="BTCUSDT", market_type="spot", timeframe="1h", limit=2, verify_clock_skew=True)
        report["probes"].append({
            "endpoint_path": "/api/v3/klines",
            "market_type": "spot",
            "symbol": "BTCUSDT",
            "timeframe": "1h",
            "raw_key_times": [r["open_time"].isoformat() for r in spot_kl],
            "received_time": spot_kl[-1]["received_time"].isoformat(),
            "is_final": [r["is_final"] for r in spot_kl],
            "availability_basis": [r["availability_basis"] for r in spot_kl],
            "count": len(spot_kl),
            "contract_valid": True,
            "status": "SUCCESS",
        })

        # 2. Perp OHLCV
        perp_kl = ad.fetch_ohlcv(symbol="BTCUSDT", market_type="perp", timeframe="1h", limit=2)
        report["probes"].append({
            "endpoint_path": "/fapi/v1/klines",
            "market_type": "perp",
            "symbol": "BTCUSDT",
            "timeframe": "1h",
            "raw_key_times": [r["open_time"].isoformat() for r in perp_kl],
            "received_time": perp_kl[-1]["received_time"].isoformat(),
            "is_final": [r["is_final"] for r in perp_kl],
            "availability_basis": [r["availability_basis"] for r in perp_kl],
            "count": len(perp_kl),
            "contract_valid": True,
            "status": "SUCCESS",
        })

        # 3. Spread (Spot & Perp)
        sp_spot = ad.fetch_spread(symbol="BTCUSDT", market_type="spot")
        sp_perp = ad.fetch_spread(symbol="BTCUSDT", market_type="perp")
        for ep, mt, sp in [("/api/v3/ticker/bookTicker", "spot", sp_spot), ("/fapi/v1/ticker/bookTicker", "perp", sp_perp)]:
            report["probes"].append({
                "endpoint_path": ep,
                "market_type": mt,
                "symbol": "BTCUSDT",
                "timeframe": "1m",
                "raw_key_times": [sp["event_time"].isoformat()],
                "received_time": sp["received_time"].isoformat(),
                "is_final": sp["is_final"],
                "availability_basis": sp["availability_basis"],
                "count": 1,
                "contract_valid": True,
                "status": "SUCCESS",
            })

        # 4. Funding History + Current Snapshot
        fr_hist = ad.fetch_funding_rate_history(symbol="BTCUSDT", limit=2)
        fr_cur = ad.fetch_current_funding_snapshot(symbol="BTCUSDT")
        report["probes"].append({
            "endpoint_path": "/fapi/v1/fundingRate",
            "market_type": "perp",
            "symbol": "BTCUSDT",
            "timeframe": fr_hist[-1]["timeframe"],
            "raw_key_times": [r["event_time"].isoformat() for r in fr_hist],
            "received_time": fr_hist[-1]["received_time"].isoformat(),
            "is_final": True,
            "availability_basis": [r["availability_basis"] for r in fr_hist],
            "count": len(fr_hist),
            "contract_valid": True,
            "status": "SUCCESS",
        })
        report["probes"].append({
            "endpoint_path": "/fapi/v1/premiumIndex",
            "market_type": "perp",
            "symbol": "BTCUSDT",
            "timeframe": fr_cur["timeframe"],
            "raw_key_times": [fr_cur["event_time"].isoformat()],
            "received_time": fr_cur["received_time"].isoformat(),
            "is_final": fr_cur["is_final"],
            "availability_basis": fr_cur["availability_basis"],
            "count": 1,
            "contract_valid": True,
            "status": "SUCCESS",
        })

        # 5. ExchangeInfo
        ex_spot = ad.fetch_exchange_info(market_type="spot", symbols=["BTCUSDT"])
        ex_perp = ad.fetch_exchange_info(market_type="perp", symbols=["BTCUSDT"])
        report["probes"].append({
            "endpoint_path": "/api/v3/exchangeInfo & /fapi/v1/exchangeInfo",
            "market_type": "spot+perp",
            "symbol": "BTCUSDT",
            "timeframe": "N/A",
            "raw_key_times": [t0.isoformat()],
            "received_time": utc_now().isoformat(),
            "is_final": True,
            "availability_basis": "PUBLIC_METADATA",
            "count": len(ex_spot) + len(ex_perp),
            "contract_valid": all(x["eligibility_status"] == "ELIGIBLE" for x in ex_spot + ex_perp),
            "status": "SUCCESS",
        })
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0
    except Exception as exc:
        report["error"] = str(exc)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 1
    finally:
        ad.close()


if __name__ == "__main__":
    sys.exit(main())
