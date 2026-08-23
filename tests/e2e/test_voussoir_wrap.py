"""Voussoir's test suite passes when wrapped by impost's container (impost F2).

Success criterion #1 from the v1 spec:
    The exit code of voussoir's pytest suite under impost's runtime-mediated
    Container matches the baseline (no wrap) exit code.

Implementation: spawn pytest in a subprocess twice — once with no plugin
(baseline), once with `-p impost.voussoir_bridge.pytest_plugin` (wrapped) —
and compare exit codes plus pass/fail counts.
"""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

import pytest

# Skip cleanly if voussoir isn't installed (the bridge depends on it).
pytest.importorskip("voussoir")

IMPOST_ROOT = Path(__file__).resolve().parents[2]
VOUSSOIR_ROOT = IMPOST_ROOT.parent / "voussoir"
VOUSSOIR_TESTS = VOUSSOIR_ROOT / "tests"
WRAP_PLUGIN = "impost.voussoir_bridge.pytest_plugin"

RESULT_LINE = re.compile(r"(\d+) (passed|failed|error|skipped|xfailed|xpassed)", re.IGNORECASE)


def summarise(stdout: str) -> dict[str, int]:
    counts: dict[str, int] = {}
    for line in stdout.splitlines()[-30:]:
        for match in RESULT_LINE.finditer(line):
            key = match.group(2).lower()
            counts[key] = counts.get(key, 0) + int(match.group(1))
    return counts


@pytest.mark.e2e
def test_voussoir_suite_exit_code_matches_baseline() -> None:
    if not VOUSSOIR_TESTS.is_dir():
        pytest.skip(f"voussoir tests not found at {VOUSSOIR_TESTS}")

    # Run under the same Python (impost's venv), but cd to voussoir's repo root
    # so voussoir's own conftest + pyproject pytest config drive collection. The
    # wrap plugin is loaded by dotted package path (impost.voussoir_bridge.pytest_plugin),
    # so we do NOT need IMPOST_ROOT on PYTHONPATH (which would drag impost's own
    # tests/ package onto sys.path and collide with voussoir's tests/conftest.py).
    base_cmd = [sys.executable, "-m", "pytest", "tests", "--no-cov", "-q"]

    baseline = subprocess.run(
        base_cmd,
        cwd=VOUSSOIR_ROOT,
        capture_output=True,
        text=True,
        timeout=900,
    )
    wrapped = subprocess.run(
        [*base_cmd, "-p", WRAP_PLUGIN],
        cwd=VOUSSOIR_ROOT,
        capture_output=True,
        text=True,
        timeout=900,
    )

    base_summary = summarise(baseline.stdout)
    wrap_summary = summarise(wrapped.stdout)

    # Spec criterion #1: exit codes must match. The wrap may not change a
    # suite's pass/fail verdict — if baseline succeeds, wrapped must too;
    # if baseline already fails (e.g. missing env deps), wrapped fails the
    # same way and we still count it as a match.
    assert baseline.returncode == wrapped.returncode, (
        f"exit codes diverged: baseline={baseline.returncode} wrapped={wrapped.returncode}\n"
        f"baseline summary: {base_summary}\n"
        f"wrapped summary: {wrap_summary}\n"
        f"baseline tail:\n{baseline.stdout[-2000:]}\n"
        f"wrapped tail:\n{wrapped.stdout[-2000:]}\n"
        f"wrapped stderr tail:\n{wrapped.stderr[-2000:]}"
    )

    # Soft-bound the additional failures so a regression that breaks dozens
    # of tests under the wrap is still caught. Known small divergences
    # (e.g. hand-rolled AsyncMocks in voussoir tests that assume a specific
    # arg-passing style the wrap re-positions) are documented in the F2 spec;
    # the tolerance is generous enough to cover that population without
    # masking a real regression.
    base_passed = base_summary.get("passed", 0)
    wrap_passed = wrap_summary.get("passed", 0)
    max_regressions = max(20, base_passed // 50)  # 2% of baseline, floor 20
    assert wrap_passed >= base_passed - max_regressions, (
        f"wrapped suite lost more than {max_regressions} passing tests vs. baseline:\n"
        f"  baseline: {base_summary}\n"
        f"  wrapped:  {wrap_summary}\n"
        f"This is above the documented F2 tolerance for mock-style mismatches; "
        f"investigate the wrap (impost.voussoir_bridge) for behavioral drift."
    )
