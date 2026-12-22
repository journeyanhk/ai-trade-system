"""PHASE 2.2 连续采集生命周期、未完成缓存隔离与确定性版本管理服务 (P0-02)。"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb

from data.contracts import validate_market_row
from data.storage.duckdb_store import DuckDBParquetStore


class MarketIngestionService:
    """管理未完成行情监控缓存与正式已完成行情的确定性修订版本分配。"""

    def __init__(self, store: DuckDBParquetStore) -> None:
        self.store = store
        # 独立未完成 K 线监控缓存（不占用正式已完成版本号）
        self._unfinalized_cache: dict[tuple[Any, ...], dict[str, Any]] = {}

    def get_unfinalized_snapshot(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        timeframe: str,
        event_time: datetime,
    ) -> dict[str, Any] | None:
        key = (exchange, market_type, symbol, timeframe, event_time.astimezone(timezone.utc))
        return self._unfinalized_cache.get(key)

    def _load_existing_versions(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
    ) -> dict[tuple[Any, ...], list[tuple[int, str]]]:
        """返回 (event_time, subtype) -> [(data_version_num, content_hash_without_version), ...]。"""
        base_dir = self.store.parquet_root / exchange / market_type / symbol / data_type / timeframe
        if not base_dir.exists() or not list(base_dir.glob("*/part_*.parquet")):
            return {}
        glob_pattern = str(base_dir / "*" / "part_*.parquet")
        con = duckdb.connect(str(self.store.duckdb_path))
        try:
            con.execute("SET TimeZone='UTC'")
            cols_info = con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [glob_pattern]).fetchall()
            col_names = {r[0] for r in cols_info}
            subtype_expr = "rate_kind" if "rate_kind" in col_names else "''"
            extra_cols = []
            if data_type == "ohlcv":
                extra_cols = ["open", "high", "low", "close", "volume", "is_final"]
            elif data_type == "funding_rate":
                extra_cols = ["funding_rate", "rate_kind", "is_final"]
            elif data_type == "spread":
                extra_cols = ["bid_price", "ask_price", "is_final"]
            extra_sql = ", ".join(extra_cols)
            rows = con.execute(
                f"""
                SELECT DISTINCT event_time, {subtype_expr} AS _sub, data_version_num, {extra_sql}
                FROM read_parquet(?)
                ORDER BY data_version_num ASC
                """,
                [glob_pattern],
            ).fetchall()
            out: dict[tuple[Any, ...], list[tuple[int, tuple[Any, ...]]]] = {}
            for r in rows:
                ev_t = r[0].astimezone(timezone.utc) if r[0].tzinfo else r[0].replace(tzinfo=timezone.utc)
                sub = r[1] or ""
                vnum = int(r[2])
                biz_sig = tuple(r[3:])
                out.setdefault((ev_t, sub), []).append((vnum, biz_sig))
            return out
        finally:
            con.close()

    @staticmethod
    def _business_signature(data_type: str, rec: dict[str, Any]) -> tuple[Any, ...]:
        if data_type == "ohlcv":
            return (rec["open"], rec["high"], rec["low"], rec["close"], rec["volume"], rec["is_final"])
        if data_type == "funding_rate":
            return (rec["funding_rate"], rec["rate_kind"], rec["is_final"])
        if data_type == "spread":
            return (rec["bid_price"], rec["ask_price"], rec["is_final"])
        return (rec["content_hash"],)

    def ingest_records(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
        records: list[dict[str, Any]],
    ) -> dict[str, Any]:
        """连续采集写入：未完成入监控缓存，已完成按业务内容分配确定性版本并幂等写入。"""
        unfinalized_updated = 0
        final_candidates: list[dict[str, Any]] = []

        for raw in records:
            rec = validate_market_row(data_type, raw)
            if not rec["is_final"]:
                key = (exchange, market_type, symbol, timeframe, rec["event_time"])
                self._unfinalized_cache[key] = rec
                unfinalized_updated += 1
                continue
            # 若此前有未完成缓存且现在已变为正式完成，清理未完成缓存
            cache_key = (exchange, market_type, symbol, timeframe, rec["event_time"])
            self._unfinalized_cache.pop(cache_key, None)
            final_candidates.append(rec)

        if not final_candidates:
            return {"written_paths": [], "unfinalized_updated": unfinalized_updated, "assigned_versions": []}

        existing_map = self._load_existing_versions(
            exchange=exchange, market_type=market_type, symbol=symbol,
            data_type=data_type, timeframe=timeframe,
        )
        to_append: list[dict[str, Any]] = []
        assigned_versions: list[str] = []

        for rec in final_candidates:
            sub = rec.get("rate_kind", "") if data_type == "funding_rate" else ""
            id_key = (rec["event_time"], sub)
            biz_sig = self._business_signature(data_type, rec)
            known = existing_map.get(id_key, [])

            matched_ver: int | None = None
            max_ver = 0
            for vnum, existing_sig in known:
                if vnum > max_ver:
                    max_ver = vnum
                if existing_sig == biz_sig and matched_ver is None:
                    matched_ver = vnum

            if matched_ver is not None:
                # 已有完全相同业务内容的正式版本：幂等跳过写入，保留首次观察证据
                assigned_versions.append(f"v{matched_ver}")
                continue

            next_ver = max_ver + 1
            target_ver_str = f"v{next_ver}"
            existing_map.setdefault(id_key, []).append((next_ver, biz_sig))

            # 使用新分配的确定性版本号重算派生字段并校验
            clean_row = dict(rec)
            clean_row["data_version"] = target_ver_str
            clean_row.pop("data_version_num", None)
            clean_row.pop("content_hash", None)
            clean_row.pop("revision_id", None)
            normalized = validate_market_row(data_type, clean_row)
            to_append.append(normalized)
            assigned_versions.append(target_ver_str)

        if not to_append:
            return {
                "written_paths": [],
                "unfinalized_updated": unfinalized_updated,
                "assigned_versions": assigned_versions,
            }

        written_paths = self.store.append_market_data_batch(
            exchange=exchange,
            market_type=market_type,
            symbol=symbol,
            data_type=data_type,
            timeframe=timeframe,
            rows=to_append,
        )
        return {
            "written_paths": written_paths,
            "unfinalized_updated": unfinalized_updated,
            "assigned_versions": assigned_versions,
        }
