#!/usr/bin/env python3
"""Verify PHASE 2.7 82-row acceptance traceability matrix against real pytest nodeids."""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MATRIX_DOC = ROOT / "docs" / "PHASE2_7_DATASET_VERSIONING.md"

EXPECTED_IDS = (
    [f"DSV-{i:02d}" for i in range(1, 33)]
    + [f"DSV-R1-{i:02d}" for i in range(1, 27)]
    + [f"DSV-R2-{i:02d}" for i in range(1, 25)]
)

ROW_RE = re.compile(r"^\|\s*(DSV-(?:R[12]-)?\d{2})\s*\|")
NODEID_RE = re.compile(r"`(tests/[^`\s]+::test_[^`\s]+)`")


def main() -> int:
    proc = subprocess.run(
        [sys.executable, "-m", "pytest", "--collect-only", "-q", *sorted(str(p.relative_to(ROOT)) for p in (ROOT / "tests").glob("test_phase2_7*.py"))],
        cwd=str(ROOT),
        capture_output=True,
        text=True,
        check=True,
    )
    collected: set[str] = set()
    cur_mod: str | None = None
    for line in proc.stdout.splitlines():
        m_mod = re.search(r"<Module\s+(test_phase2_7[^>\s]+\.py)>", line)
        if m_mod:
            cur_mod = f"tests/{m_mod.group(1)}"
            continue
        m_fn = re.search(r"<Function\s+(test_[^>\s]+)>", line)
        if m_fn and cur_mod:
            collected.add(f"{cur_mod}::{m_fn.group(1)}")

    text = MATRIX_DOC.read_text(encoding="utf-8")
    seen_ids: list[str] = []
    missing_refs: list[tuple[str, str]] = []
    valid_refs = 0
    doc_only = 0
    partial_ids: list[str] = []
    mock_ids: list[str] = []
    not_impl_ids: list[str] = []

    for line in text.splitlines():
        m = ROW_RE.match(line)
        if not m:
            continue
        dsv_id = m.group(1)
        seen_ids.append(dsv_id)
        cols = [c.strip() for c in line.strip().strip("|").split("|")]
        status_col = cols[5] if len(cols) > 5 else ""
        if "PARTIAL" in status_col:
            partial_ids.append(dsv_id)
        if "MOCK_VERIFIED" in status_col:
            mock_ids.append(dsv_id)
        if "NOT_IMPLEMENTED" in status_col:
            not_impl_ids.append(dsv_id)

        refs = NODEID_RE.findall(line)
        if not refs:
            doc_only += 1
        else:
            for ref in refs:
                if ref in collected:
                    valid_refs += 1
                else:
                    missing_refs.append((dsv_id, ref))

    dup_ids = sorted({x for x in seen_ids if seen_ids.count(x) > 1})
    missing_ids = sorted(set(EXPECTED_IDS) - set(seen_ids))
    extra_ids = sorted(set(seen_ids) - set(EXPECTED_IDS))

    print(f"collected_nodeids={len(collected)}")
    print(f"matrix_rows={len(seen_ids)} expected={len(EXPECTED_IDS)}")
    print(f"valid_refs={valid_refs} missing_refs={len(missing_refs)} doc_only_rows={doc_only}")
    print(f"duplicate_ids={dup_ids} missing_ids={missing_ids} extra_ids={extra_ids}")
    print(f"PARTIAL={partial_ids}")
    print(f"MOCK_VERIFIED={mock_ids}")
    print(f"NOT_IMPLEMENTED={not_impl_ids}")

    if missing_refs:
        for dsv_id, ref in missing_refs:
            print(f"MISSING_REF: {dsv_id} -> {ref}", file=sys.stderr)
    if dup_ids or missing_ids or extra_ids or missing_refs:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
