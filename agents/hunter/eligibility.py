"""PHASE 3 R3 正式确定性研究资格守卫（ResearchDataEligibility）。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


_ALLOWED_QUALIFICATIONS = frozenset({"VERIFIED_PIT"})
_ALLOWED_QUERY_MODES = frozenset({"OBSERVED_AS_OF", "MARKET_AS_OF"})
_DISALLOWED_ZONES = frozenset({"Sealed Holdout", "SEALED_HOLDOUT"})


@dataclass(frozen=True)
class EligibilityResult:
    eligible: bool
    reason_code: str | None
    reasons: tuple[str, ...] = ()


class ResearchDataEligibility:
    """区分 FROZEN / VERIFIED_PIT / HEALTHY / RESEARCH_ELIGIBLE，严禁资格不合格数据进入正式扫描与 AI 假设。"""

    @staticmethod
    def evaluate(summary: dict[str, Any]) -> EligibilityResult:
        reasons: list[str] = []
        status = str(summary.get("status") or "")
        qual = str(summary.get("data_qualification") or "")
        qmode = str(summary.get("query_mode") or "")
        zone = str(summary.get("data_zone") or "")

        if status != "FROZEN":
            reasons.append(f"dataset_not_frozen:{status}")
        if qual not in _ALLOWED_QUALIFICATIONS:
            reasons.append(f"disallowed_qualification:{qual}")
        if qmode not in _ALLOWED_QUERY_MODES:
            reasons.append(f"disallowed_query_mode:{qmode}")
        if zone in _DISALLOWED_ZONES:
            reasons.append(f"disallowed_data_zone:{zone}")

        if reasons:
            return EligibilityResult(
                eligible=False,
                reason_code="QUALITY_REJECTED",
                reasons=tuple(reasons),
            )
        return EligibilityResult(eligible=True, reason_code=None, reasons=())
