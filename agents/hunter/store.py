"""PHASE 3 R1 Market Hunter 不可变运行报告存储（SQLite WAL，摘要完整性校验，禁止覆盖与静默篡改）。"""

from __future__ import annotations

import sqlite3
from pathlib import Path

from agents.hunter.models import HunterRunReport, compute_report_content_digest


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
