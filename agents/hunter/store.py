"""PHASE 3 Market Hunter 不可变运行报告存储（SQLite WAL，保留全部失败与拒绝记录）。"""

from __future__ import annotations

import sqlite3
from pathlib import Path

from agents.hunter.models import HunterRunReport


class HunterRunStore:
    """持久化全部 Market Hunter 运行报告（禁止静默删除或覆盖历史失败记录）。"""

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
            con.execute(
                """
                CREATE TABLE IF NOT EXISTS hunter_runs (
                    run_id TEXT PRIMARY KEY,
                    trace_id TEXT NOT NULL,
                    dataset_version_id TEXT NOT NULL,
                    manifest_digest TEXT NOT NULL,
                    decision_time TEXT NOT NULL,
                    status TEXT NOT NULL,
                    report_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
                """
            )
            con.commit()
        finally:
            con.close()

    def save_run(self, report: HunterRunReport) -> None:
        con = self._connect()
        try:
            con.execute(
                """
                INSERT INTO hunter_runs (
                    run_id, trace_id, dataset_version_id, manifest_digest,
                    decision_time, status, report_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    report.run_id,
                    report.trace_id,
                    report.dataset_version_id,
                    report.manifest_digest,
                    report.decision_time.isoformat(),
                    report.status,
                    report.model_dump_json(),
                    report.created_at.isoformat(),
                ),
            )
            con.commit()
        finally:
            con.close()

    def get_run(self, run_id: str) -> HunterRunReport | None:
        con = self._connect()
        try:
            row = con.execute("SELECT report_json FROM hunter_runs WHERE run_id = ?", (run_id,)).fetchone()
            return HunterRunReport.model_validate_json(row[0]) if row else None
        finally:
            con.close()

    def list_runs(self, *, dataset_version_id: str | None = None) -> list[HunterRunReport]:
        con = self._connect()
        try:
            if dataset_version_id is not None:
                rows = con.execute(
                    "SELECT report_json FROM hunter_runs WHERE dataset_version_id = ? ORDER BY created_at ASC",
                    (dataset_version_id,),
                ).fetchall()
            else:
                rows = con.execute("SELECT report_json FROM hunter_runs ORDER BY created_at ASC").fetchall()
            return [HunterRunReport.model_validate_json(r[0]) for r in rows]
        finally:
            con.close()
