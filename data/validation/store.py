"""PHASE 2.6 数据质量报告与异常事件持久化存储（SQLite WAL，单事务原子写入，保留全部失败与异常历史）。"""

from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

from data.validation.models import (
    AnomalySeverity,
    AnomalyType,
    DataAnomalyEvent,
    DataQualityReport,
    DataQualityStatus,
)


class DataQualityStore:
    """持久化全部数据质量评估报告与异常事件（禁止静默删除）。"""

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
                CREATE TABLE IF NOT EXISTS quality_reports (
                    report_id TEXT PRIMARY KEY,
                    exchange TEXT NOT NULL,
                    market_type TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    data_type TEXT NOT NULL,
                    timeframe TEXT NOT NULL,
                    window_start TEXT NOT NULL,
                    window_end TEXT NOT NULL,
                    evaluated_at TEXT NOT NULL,
                    status TEXT NOT NULL,
                    expected_slots INTEGER NOT NULL,
                    observed_slots INTEGER NOT NULL,
                    missing_slots INTEGER NOT NULL,
                    duplicate_count INTEGER NOT NULL,
                    late_count INTEGER NOT NULL,
                    revision_count INTEGER NOT NULL,
                    critical_count INTEGER NOT NULL,
                    warning_count INTEGER NOT NULL,
                    completeness_ratio TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_qr_lookup
                    ON quality_reports(exchange, market_type, symbol, data_type, timeframe, evaluated_at);

                CREATE TABLE IF NOT EXISTS quality_anomalies (
                    anomaly_id TEXT PRIMARY KEY,
                    report_id TEXT NOT NULL,
                    anomaly_type TEXT NOT NULL,
                    severity TEXT NOT NULL,
                    exchange TEXT NOT NULL,
                    market_type TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    data_type TEXT NOT NULL,
                    timeframe TEXT NOT NULL,
                    event_time TEXT NOT NULL,
                    detected_at TEXT NOT NULL,
                    details TEXT NOT NULL,
                    metric_value TEXT,
                    threshold TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_qa_report
                    ON quality_anomalies(report_id);
                CREATE INDEX IF NOT EXISTS idx_qa_filter
                    ON quality_anomalies(symbol, anomaly_type, severity, event_time);
                """
            )
            con.commit()
        finally:
            con.close()

    def record_report(self, report: DataQualityReport) -> None:
        """在同一 SQLite 事务内原子持久化报告与其全部异常事件。"""
        con = self._connect()
        try:
            con.execute("BEGIN IMMEDIATE")
            con.execute(
                """
                INSERT OR REPLACE INTO quality_reports
                (report_id, exchange, market_type, symbol, data_type, timeframe,
                 window_start, window_end, evaluated_at, status,
                 expected_slots, observed_slots, missing_slots, duplicate_count,
                 late_count, revision_count, critical_count, warning_count, completeness_ratio)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    report.report_id,
                    report.exchange,
                    report.market_type,
                    report.symbol,
                    report.data_type,
                    report.timeframe,
                    report.window_start.astimezone(timezone.utc).isoformat(),
                    report.window_end.astimezone(timezone.utc).isoformat(),
                    report.evaluated_at.astimezone(timezone.utc).isoformat(),
                    report.status.value,
                    int(report.expected_slots),
                    int(report.observed_slots),
                    int(report.missing_slots),
                    int(report.duplicate_count),
                    int(report.late_count),
                    int(report.revision_count),
                    int(report.critical_count),
                    int(report.warning_count),
                    str(report.completeness_ratio) if report.completeness_ratio is not None else None,
                ],
            )
            for a in report.anomalies:
                con.execute(
                    """
                    INSERT OR IGNORE INTO quality_anomalies
                    (anomaly_id, report_id, anomaly_type, severity, exchange, market_type,
                     symbol, data_type, timeframe, event_time, detected_at, details,
                     metric_value, threshold)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        a.anomaly_id,
                        report.report_id,
                        a.anomaly_type.value,
                        a.severity.value,
                        a.exchange,
                        a.market_type,
                        a.symbol,
                        a.data_type,
                        a.timeframe,
                        a.event_time.astimezone(timezone.utc).isoformat(),
                        a.detected_at.astimezone(timezone.utc).isoformat(),
                        a.details,
                        str(a.metric_value) if a.metric_value is not None else None,
                        str(a.threshold) if a.threshold is not None else None,
                    ],
                )
            con.commit()
        except Exception:
            con.rollback()
            raise
        finally:
            con.close()

    def get_report(self, report_id: str) -> DataQualityReport | None:
        con = self._connect()
        try:
            r = con.execute(
                """
                SELECT report_id, exchange, market_type, symbol, data_type, timeframe,
                       window_start, window_end, evaluated_at, status,
                       expected_slots, observed_slots, missing_slots, duplicate_count,
                       late_count, revision_count, critical_count, warning_count, completeness_ratio
                FROM quality_reports WHERE report_id = ?
                """,
                [report_id],
            ).fetchone()
            if r is None:
                return None
            anom_rows = con.execute(
                """
                SELECT anomaly_id, anomaly_type, severity, exchange, market_type, symbol,
                       data_type, timeframe, event_time, detected_at, details, metric_value, threshold
                FROM quality_anomalies WHERE report_id = ? ORDER BY event_time ASC, anomaly_id ASC
                """,
                [report_id],
            ).fetchall()
            anomalies = tuple(
                DataAnomalyEvent(
                    anomaly_id=ar[0],
                    anomaly_type=AnomalyType(ar[1]),
                    severity=AnomalySeverity(ar[2]),
                    exchange=ar[3],
                    market_type=ar[4],
                    symbol=ar[5],
                    data_type=ar[6],
                    timeframe=ar[7],
                    event_time=datetime.fromisoformat(ar[8]).astimezone(timezone.utc),
                    detected_at=datetime.fromisoformat(ar[9]).astimezone(timezone.utc),
                    details=ar[10],
                    metric_value=Decimal(ar[11]) if ar[11] is not None else None,
                    threshold=Decimal(ar[12]) if ar[12] is not None else None,
                )
                for ar in anom_rows
            )
            return DataQualityReport(
                report_id=r[0],
                exchange=r[1],
                market_type=r[2],
                symbol=r[3],
                data_type=r[4],
                timeframe=r[5],
                window_start=datetime.fromisoformat(r[6]).astimezone(timezone.utc),
                window_end=datetime.fromisoformat(r[7]).astimezone(timezone.utc),
                evaluated_at=datetime.fromisoformat(r[8]).astimezone(timezone.utc),
                status=DataQualityStatus(r[9]),
                expected_slots=int(r[10]),
                observed_slots=int(r[11]),
                missing_slots=int(r[12]),
                duplicate_count=int(r[13]),
                late_count=int(r[14]),
                revision_count=int(r[15]),
                critical_count=int(r[16]),
                warning_count=int(r[17]),
                completeness_ratio=Decimal(r[18]) if r[18] is not None else None,
                anomalies=anomalies,
            )
        finally:
            con.close()

    def list_anomalies(
        self,
        *,
        symbol: str | None = None,
        anomaly_type: AnomalyType | None = None,
        severity: AnomalySeverity | None = None,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if symbol is not None:
            clauses.append("symbol = ?")
            params.append(symbol.strip().upper())
        if anomaly_type is not None:
            clauses.append("anomaly_type = ?")
            params.append(anomaly_type.value)
        if severity is not None:
            clauses.append("severity = ?")
            params.append(severity.value)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        con = self._connect()
        try:
            rows = con.execute(
                f"""
                SELECT anomaly_id, report_id, anomaly_type, severity, exchange, market_type,
                       symbol, data_type, timeframe, event_time, detected_at, details,
                       metric_value, threshold
                FROM quality_anomalies {where}
                ORDER BY detected_at DESC, event_time ASC
                """,
                params,
            ).fetchall()
            return [
                {
                    "anomaly_id": r[0],
                    "report_id": r[1],
                    "anomaly_type": r[2],
                    "severity": r[3],
                    "exchange": r[4],
                    "market_type": r[5],
                    "symbol": r[6],
                    "data_type": r[7],
                    "timeframe": r[8],
                    "event_time": datetime.fromisoformat(r[9]).astimezone(timezone.utc),
                    "detected_at": datetime.fromisoformat(r[10]).astimezone(timezone.utc),
                    "details": r[11],
                    "metric_value": Decimal(r[12]) if r[12] is not None else None,
                    "threshold": Decimal(r[13]) if r[13] is not None else None,
                }
                for r in rows
            ]
        finally:
            con.close()
