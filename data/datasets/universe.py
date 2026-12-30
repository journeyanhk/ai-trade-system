"""PHASE 2.7 模块 F: 历史资产池版本与知识时间（Point-in-Time）防幸存者偏差。"""

from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Sequence

from data.contracts import DataConflictError, DataContractError
from data.datasets.models import canonical_json_bytes, require_utc, sha256_hex


@dataclass(frozen=True)
class AssetUniverseEntry:
    """单个资产在指定知识时间与有效区间内的上市与研究资格记录。"""

    exchange: str
    market_type: str
    symbol: str
    canonical_instrument_id: str
    effective_from: datetime
    effective_to: datetime | None
    known_at: datetime
    listing_status: str  # LISTED | DELISTED | UNKNOWN
    eligibility_status: str  # ELIGIBLE | INELIGIBLE | UNKNOWN
    eligibility_reason: str
    source_proof: str
    rule_version: str

    def __post_init__(self) -> None:
        ef = require_utc(self.effective_from, "effective_from")
        ka = require_utc(self.known_at, "known_at")
        et = require_utc(self.effective_to, "effective_to") if self.effective_to is not None else None
        if et is not None and et <= ef:
            raise DataContractError("PHASE 2.7: AssetUniverseEntry effective_to 必须严格晚于 effective_from")
        if self.listing_status not in {"LISTED", "DELISTED", "UNKNOWN"}:
            raise DataContractError(f"PHASE 2.7: 非法 listing_status: {self.listing_status!r}")
        if self.eligibility_status not in {"ELIGIBLE", "INELIGIBLE", "UNKNOWN"}:
            raise DataContractError(f"PHASE 2.7: 非法 eligibility_status: {self.eligibility_status!r}")
        if not self.source_proof.strip() or not self.rule_version.strip():
            raise DataContractError("PHASE 2.7: AssetUniverseEntry 必须提供 source_proof 与 rule_version")
        object.__setattr__(self, "effective_from", ef)
        object.__setattr__(self, "effective_to", et)
        object.__setattr__(self, "known_at", ka)
        object.__setattr__(self, "exchange", self.exchange.strip().lower())
        object.__setattr__(self, "market_type", self.market_type.strip().lower())
        object.__setattr__(self, "symbol", self.symbol.strip().upper())

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "exchange": self.exchange,
            "market_type": self.market_type,
            "symbol": self.symbol,
            "canonical_instrument_id": self.canonical_instrument_id,
            "effective_from": self.effective_from,
            "effective_to": self.effective_to,
            "known_at": self.known_at,
            "listing_status": self.listing_status,
            "eligibility_status": self.eligibility_status,
            "eligibility_reason": self.eligibility_reason,
            "source_proof": self.source_proof,
            "rule_version": self.rule_version,
        }


class AssetUniverseRegistry:
    """不可变历史资产池版本注册表（严禁使用未来上市/退市/规则回推过去）。"""

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        con = sqlite3.connect(str(self.db_path), timeout=30.0)
        con.execute("PRAGMA journal_mode=WAL")
        return con

    def _init_schema(self) -> None:
        con = self._connect()
        try:
            con.executescript(
                """
                CREATE TABLE IF NOT EXISTS asset_universe_versions (
                    asset_universe_version_id TEXT PRIMARY KEY,
                    universe_name TEXT NOT NULL,
                    rule_version TEXT NOT NULL,
                    content_digest TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    created_by TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS asset_universe_entries (
                    asset_universe_version_id TEXT NOT NULL,
                    exchange TEXT NOT NULL,
                    market_type TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    canonical_instrument_id TEXT NOT NULL,
                    effective_from TEXT NOT NULL,
                    effective_to TEXT,
                    known_at TEXT NOT NULL,
                    listing_status TEXT NOT NULL,
                    eligibility_status TEXT NOT NULL,
                    eligibility_reason TEXT NOT NULL,
                    source_proof TEXT NOT NULL,
                    rule_version TEXT NOT NULL,
                    PRIMARY KEY (
                        asset_universe_version_id, exchange, market_type, symbol,
                        effective_from, known_at, rule_version
                    )
                );
                """
            )
            con.commit()
        finally:
            con.close()

    def register_version(
        self,
        *,
        asset_universe_version_id: str,
        universe_name: str,
        rule_version: str,
        entries: Sequence[AssetUniverseEntry],
        created_at: datetime,
        created_by: str,
    ) -> str:
        sorted_entries = sorted(
            entries,
            key=lambda e: (
                e.exchange,
                e.market_type,
                e.symbol,
                e.effective_from.isoformat(timespec="microseconds"),
                e.known_at.isoformat(timespec="microseconds"),
                e.rule_version,
            ),
        )
        digest = sha256_hex(
            canonical_json_bytes(
                {
                    "universe_name": universe_name,
                    "rule_version": rule_version,
                    "entries": [e.to_canonical_dict() for e in sorted_entries],
                }
            )
        )
        con = self._connect()
        try:
            con.execute("BEGIN IMMEDIATE")
            existing = con.execute(
                "SELECT content_digest FROM asset_universe_versions WHERE asset_universe_version_id = ?",
                [asset_universe_version_id],
            ).fetchone()
            if existing is not None:
                if existing[0] == digest:
                    con.commit()
                    return digest
                raise DataConflictError(
                    f"PHASE 2.7: 资产池版本 {asset_universe_version_id!r} 已存在且内容冲突"
                )
            con.execute(
                """
                INSERT INTO asset_universe_versions
                (asset_universe_version_id, universe_name, rule_version, content_digest, created_at, created_by)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                [
                    asset_universe_version_id,
                    universe_name,
                    rule_version,
                    digest,
                    require_utc(created_at, "created_at").isoformat(timespec="microseconds"),
                    created_by,
                ],
            )
            for e in sorted_entries:
                con.execute(
                    """
                    INSERT INTO asset_universe_entries
                    (asset_universe_version_id, exchange, market_type, symbol, canonical_instrument_id,
                     effective_from, effective_to, known_at, listing_status, eligibility_status,
                     eligibility_reason, source_proof, rule_version)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        asset_universe_version_id,
                        e.exchange,
                        e.market_type,
                        e.symbol,
                        e.canonical_instrument_id,
                        e.effective_from.isoformat(timespec="microseconds"),
                        e.effective_to.isoformat(timespec="microseconds") if e.effective_to else None,
                        e.known_at.isoformat(timespec="microseconds"),
                        e.listing_status,
                        e.eligibility_status,
                        e.eligibility_reason,
                        e.source_proof,
                        e.rule_version,
                    ],
                )
            con.commit()
            return digest
        except Exception:
            con.rollback()
            raise
        finally:
            con.close()

    def get_version_meta(self, asset_universe_version_id: str) -> tuple[str, str]:
        """P27-P1-02: 校验资产池版本存在并返回 (content_digest, rule_version)。"""
        con = self._connect()
        try:
            row = con.execute(
                "SELECT content_digest, rule_version FROM asset_universe_versions WHERE asset_universe_version_id = ?",
                [asset_universe_version_id],
            ).fetchone()
            if row is None:
                raise DataContractError(f"DSV-R1-20: 资产池版本不存在: {asset_universe_version_id!r}")
            return str(row[0]), str(row[1])
        finally:
            con.close()

    def verify_version_integrity(
        self,
        asset_universe_version_id: str,
        *,
        expected_digest: str | None = None,
    ) -> tuple[str, str]:
        """R2-P0-04 / DSV-R2-17: 重新读取全部资产池 entries 并重算规范化 SHA-256，防止直接篡改条目。"""
        con = self._connect()
        try:
            ver = con.execute(
                "SELECT universe_name, rule_version, content_digest FROM asset_universe_versions WHERE asset_universe_version_id = ?",
                [asset_universe_version_id],
            ).fetchone()
            if ver is None:
                raise DataContractError(f"DSV-R1-20: 资产池版本不存在: {asset_universe_version_id!r}")
            uname, rver, stored_digest = str(ver[0]), str(ver[1]), str(ver[2])
            rows = con.execute(
                """
                SELECT exchange, market_type, symbol, canonical_instrument_id,
                       effective_from, effective_to, known_at, listing_status,
                       eligibility_status, eligibility_reason, source_proof, rule_version
                FROM asset_universe_entries
                WHERE asset_universe_version_id = ?
                ORDER BY exchange, market_type, symbol, effective_from ASC, known_at ASC, rule_version ASC
                """,
                [asset_universe_version_id],
            ).fetchall()
        finally:
            con.close()

        entries = [
            AssetUniverseEntry(
                exchange=r[0],
                market_type=r[1],
                symbol=r[2],
                canonical_instrument_id=r[3],
                effective_from=datetime.fromisoformat(r[4]).astimezone(timezone.utc),
                effective_to=datetime.fromisoformat(r[5]).astimezone(timezone.utc) if r[5] else None,
                known_at=datetime.fromisoformat(r[6]).astimezone(timezone.utc),
                listing_status=r[7],
                eligibility_status=r[8],
                eligibility_reason=r[9],
                source_proof=r[10],
                rule_version=r[11],
            )
            for r in rows
        ]
        sorted_entries = sorted(
            entries,
            key=lambda e: (
                e.exchange,
                e.market_type,
                e.symbol,
                e.effective_from.isoformat(timespec="microseconds"),
                e.known_at.isoformat(timespec="microseconds"),
                e.rule_version,
            ),
        )
        recomputed = sha256_hex(
            canonical_json_bytes(
                {
                    "universe_name": uname,
                    "rule_version": rver,
                    "entries": [e.to_canonical_dict() for e in sorted_entries],
                }
            )
        )
        if recomputed != stored_digest:
            raise DataConflictError(
                f"DSV-R2-17: 资产池 {asset_universe_version_id!r} 条目内容已被篡改 "
                f"(重算={recomputed[:12]} != 存储={stored_digest[:12]})"
            )
        if expected_digest is not None and recomputed != expected_digest:
            raise DataConflictError(
                f"DSV-R2-17: 资产池 {asset_universe_version_id!r} 与冻结预期摘要不一致 "
                f"(重算={recomputed[:12]} != 预期={expected_digest[:12]})"
            )
        return recomputed, rver

    def query_universe_as_of(
        self,
        *,
        asset_universe_version_id: str,
        as_of_time: datetime,
        decision_time: datetime | None = None,
        eligible_only: bool = True,
    ) -> list[AssetUniverseEntry]:
        """按历史生效时间与知识时间查询当时可见资产池（防幸存者偏差与未来规则泄漏）。"""
        at = require_utc(as_of_time, "as_of_time")
        dt = require_utc(decision_time, "decision_time") if decision_time is not None else at
        con = self._connect()
        try:
            ver = con.execute(
                "SELECT 1 FROM asset_universe_versions WHERE asset_universe_version_id = ?",
                [asset_universe_version_id],
            ).fetchone()
            if ver is None:
                raise DataContractError(f"PHASE 2.7: 不存在的资产池版本 {asset_universe_version_id!r}")
            rows = con.execute(
                """
                SELECT exchange, market_type, symbol, canonical_instrument_id,
                       effective_from, effective_to, known_at, listing_status,
                       eligibility_status, eligibility_reason, source_proof, rule_version
                FROM asset_universe_entries
                WHERE asset_universe_version_id = ?
                ORDER BY exchange, market_type, symbol, known_at ASC, effective_from ASC
                """,
                [asset_universe_version_id],
            ).fetchall()
        finally:
            con.close()

        # 严格过滤 known_at <= decision_time 且 effective_from <= as_of_time < effective_to
        latest_by_inst: dict[tuple[str, str, str], AssetUniverseEntry] = {}
        for r in rows:
            ef = datetime.fromisoformat(r[4]).astimezone(timezone.utc)
            et = datetime.fromisoformat(r[5]).astimezone(timezone.utc) if r[5] else None
            ka = datetime.fromisoformat(r[6]).astimezone(timezone.utc)
            if ka > dt:
                continue
            if ef > at:
                continue
            if et is not None and at >= et:
                continue
            entry = AssetUniverseEntry(
                exchange=r[0],
                market_type=r[1],
                symbol=r[2],
                canonical_instrument_id=r[3],
                effective_from=ef,
                effective_to=et,
                known_at=ka,
                listing_status=r[7],
                eligibility_status=r[8],
                eligibility_reason=r[9],
                source_proof=r[10],
                rule_version=r[11],
            )
            latest_by_inst[(entry.exchange, entry.market_type, entry.symbol)] = entry

        out = list(latest_by_inst.values())
        if eligible_only:
            out = [e for e in out if e.listing_status == "LISTED" and e.eligibility_status == "ELIGIBLE"]
        return sorted(out, key=lambda e: (e.exchange, e.market_type, e.symbol))
