"""PHASE 3 R1 Market Hunter 不可变运行报告存储（SQLite WAL，摘要完整性校验，禁止覆盖与静默篡改）。"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from agents.hunter.models import HunterRunReport, compute_report_content_digest

_R3_COVERAGE_KEYS = (
    "series_count",
    "completed_detectors_count",
    "skipped_detectors_count",
    "quality_rejected_count",
    "coverage_status",
)


class HunterRunStore:
    """持久化全部 Market Hunter 运行报告（追加写入、禁止重复 run_id 覆盖、重开校验 SHA-256 摘要）。"""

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
            cols_info = con.execute("PRAGMA table_info(hunter_runs)").fetchall()
            if cols_info:
                col_names = {r[1] for r in cols_info}
                if "report_content_digest" not in col_names:
                    raise ValueError(
                        "MIGRATION_REQUIRED: 检测到旧版 hunter_runs 缺少 report_content_digest 列，禁止静默清库或覆盖"
                    )
            con.execute(
                """
                CREATE TABLE IF NOT EXISTS hunter_runs (
                    run_id TEXT PRIMARY KEY,
                    trace_id TEXT NOT NULL,
                    dataset_version_id TEXT NOT NULL,
                    manifest_digest TEXT NOT NULL,
                    decision_time TEXT NOT NULL,
                    status TEXT NOT NULL,
                    report_content_digest TEXT NOT NULL DEFAULT '',
                    report_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
                """
            )
            con.execute(
                """
                CREATE TABLE IF NOT EXISTS hunter_run_claims (
                    run_id TEXT PRIMARY KEY,
                    logical_task_id TEXT NOT NULL,
                    trace_id TEXT NOT NULL,
                    dataset_version_id TEXT NOT NULL,
                    decision_time TEXT NOT NULL,
                    claim_status TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
                """
            )
            con.commit()
        finally:
            con.close()

    def claim_run(
        self,
        *,
        run_id: str,
        logical_task_id: str,
        trace_id: str,
        dataset_version_id: str,
        decision_time: datetime,
    ) -> None:
        """R4-A2 / R5-A3: 原子申请运行权；同时校验 hunter_run_claims 与历史 hunter_runs，杜绝并发覆盖与历史报告重跑。"""
        con = self._connect()
        try:
            con.execute("BEGIN IMMEDIATE")
            existing_run = con.execute(
                "SELECT 1 FROM hunter_runs WHERE run_id = ?",
                (run_id,),
            ).fetchone()
            if existing_run is not None:
                con.execute("ROLLBACK")
                raise ValueError(f"禁止重复运行已存在历史报告的 run_id: {run_id}")
            try:
                con.execute(
                    """
                    INSERT INTO hunter_run_claims (
                        run_id, logical_task_id, trace_id, dataset_version_id,
                        decision_time, claim_status, created_at
                    ) VALUES (?, ?, ?, ?, ?, 'CLAIMED', ?)
                    """,
                    (
                        run_id,
                        logical_task_id,
                        trace_id,
                        dataset_version_id,
                        decision_time.isoformat(),
                        datetime.now(timezone.utc).isoformat(),
                    ),
                )
                con.execute("COMMIT")
            except sqlite3.IntegrityError as exc:
                con.execute("ROLLBACK")
                raise ValueError(f"禁止重复运行已申请的 run_id: {run_id}") from exc
        finally:
            con.close()

    def finalize_claimed_run(self, report: HunterRunReport) -> HunterRunReport:
        """R5-A2: 单一 BEGIN IMMEDIATE 事务内原子写入不可变 hunter_runs 并更新 claim_status，任一步失败整体回滚。"""
        expected_digest = compute_report_content_digest(report)
        if report.report_content_digest and report.report_content_digest != expected_digest:
            raise ValueError("报告自带 report_content_digest 与正文计算结果不一致")
        stamped = report.model_copy(update={"report_content_digest": expected_digest})
        con = self._connect()
        try:
            con.execute("BEGIN IMMEDIATE")
            try:
                claim_row = con.execute(
                    "SELECT claim_status FROM hunter_run_claims WHERE run_id = ?",
                    (stamped.run_id,),
                ).fetchone()
                if claim_row is None or claim_row[0] != "CLAIMED":
                    raise ValueError(
                        f"运行权状态无效，禁止提交报告: run_id={stamped.run_id}, claim_status={claim_row[0] if claim_row else None}"
                    )
                con.execute(
                    """
                    INSERT INTO hunter_runs (
                        run_id, trace_id, dataset_version_id, manifest_digest,
                        decision_time, status, report_content_digest, report_json, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        stamped.run_id,
                        stamped.trace_id,
                        stamped.dataset_version_id,
                        stamped.manifest_digest,
                        stamped.decision_time.isoformat(),
                        stamped.status,
                        stamped.report_content_digest,
                        stamped.model_dump_json(),
                        stamped.created_at.isoformat(),
                    ),
                )
                cur = con.execute(
                    "UPDATE hunter_run_claims SET claim_status = ? WHERE run_id = ? AND claim_status = 'CLAIMED'",
                    (stamped.status, stamped.run_id),
                )
                if cur.rowcount != 1:
                    raise ValueError(f"更新 claim_status 失败 (rowcount={cur.rowcount}): run_id={stamped.run_id}")
                con.execute("COMMIT")
            except Exception:
                con.execute("ROLLBACK")
                raise
        finally:
            con.close()
        return stamped

    def update_claim_status(self, run_id: str, claim_status: str) -> None:
        con = self._connect()
        try:
            con.execute(
                "UPDATE hunter_run_claims SET claim_status = ? WHERE run_id = ?",
                (claim_status, run_id),
            )
            con.commit()
        finally:
            con.close()

    def save_run(self, report: HunterRunReport) -> HunterRunReport:
        expected_digest = compute_report_content_digest(report)
        if report.report_content_digest and report.report_content_digest != expected_digest:
            raise ValueError("报告自带 report_content_digest 与正文计算结果不一致")
        stamped = report.model_copy(update={"report_content_digest": expected_digest})
        con = self._connect()
        try:
            try:
                con.execute(
                    """
                    INSERT INTO hunter_runs (
                        run_id, trace_id, dataset_version_id, manifest_digest,
                        decision_time, status, report_content_digest, report_json, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        stamped.run_id,
                        stamped.trace_id,
                        stamped.dataset_version_id,
                        stamped.manifest_digest,
                        stamped.decision_time.isoformat(),
                        stamped.status,
                        stamped.report_content_digest,
                        stamped.model_dump_json(),
                        stamped.created_at.isoformat(),
                    ),
                )
                con.commit()
            except sqlite3.IntegrityError as exc:
                raise ValueError(f"禁止覆盖已存在的 run_id: {stamped.run_id}") from exc
        finally:
            con.close()
        return stamped

    @staticmethod
    def _verify_and_parse(row: tuple[str, str, str, str, str, str, str, str, str]) -> HunterRunReport:
        run_id, trace_id, dsv_id, mf_digest, dec_time, status, persisted_digest, report_json, created_at = row
        raw_obj = json.loads(report_json)
        if isinstance(raw_obj, dict) and any(k not in raw_obj for k in _R3_COVERAGE_KEYS):
            raise ValueError(
                f"MIGRATION_REQUIRED: 检测到 R2 历史报告缺少 R3 覆盖字段 (run_id={run_id})，禁止静默重算或覆盖"
            )
        rep = HunterRunReport.model_validate_json(report_json)
        expected = compute_report_content_digest(rep)
        if not persisted_digest or persisted_digest != expected or rep.report_content_digest != expected:
            raise ValueError(f"hunter_runs 报告摘要完整性校验失败: run_id={run_id}")
        if (
            rep.run_id != run_id
            or rep.trace_id != trace_id
            or rep.dataset_version_id != dsv_id
            or rep.manifest_digest != mf_digest
            or rep.status != status
            or rep.decision_time.isoformat() != dec_time
            or rep.created_at.isoformat() != created_at
        ):
            raise ValueError(f"hunter_runs 索引列与报告正文不一致: run_id={run_id}")
        return rep

    def get_run(self, run_id: str) -> HunterRunReport | None:
        con = self._connect()
        try:
            row = con.execute(
                "SELECT run_id, trace_id, dataset_version_id, manifest_digest, decision_time, status, report_content_digest, report_json, created_at "
                "FROM hunter_runs WHERE run_id = ?",
                (run_id,),
            ).fetchone()
            return self._verify_and_parse(row) if row else None
        finally:
            con.close()

    def list_runs(self, *, dataset_version_id: str | None = None) -> list[HunterRunReport]:
        con = self._connect()
        try:
            if dataset_version_id is not None:
                rows = con.execute(
                    "SELECT run_id, trace_id, dataset_version_id, manifest_digest, decision_time, status, report_content_digest, report_json, created_at "
                    "FROM hunter_runs WHERE dataset_version_id = ? ORDER BY created_at ASC",
                    (dataset_version_id,),
                ).fetchall()
            else:
                rows = con.execute(
                    "SELECT run_id, trace_id, dataset_version_id, manifest_digest, decision_time, status, report_content_digest, report_json, created_at "
                    "FROM hunter_runs ORDER BY created_at ASC"
                ).fetchall()
            return [self._verify_and_parse(r) for r in rows]
        finally:
            con.close()
