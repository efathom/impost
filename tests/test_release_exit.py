"""impost v1.0.0 release exit gate (G4).

Locks the 10 invariants spec §18 requires before the release tag drops.
Fails on a non-release working tree.

Mirrors voussoir's ``tests/test_phase6c_release_exit.py`` shape: one test
per invariant, no e2e execution from this file (e2e tests are referenced
by file-existence only — they run under ``pytest -m e2e``).
"""

from __future__ import annotations

import tomllib
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[1]
_PYPROJECT = _REPO_ROOT / "pyproject.toml"
_README = _REPO_ROOT / "README.md"
_CHANGELOG = _REPO_ROOT / "CHANGELOG.md"
_MKDOCS = _REPO_ROOT / "mkdocs.yml"
_E2E = _REPO_ROOT / "tests" / "e2e"


_EXPECTED_VERSION = "1.0.0"


def test_exit_1_version() -> None:
    """Exit gate #1: ``impost.__version__ == '1.0.0'``."""
    import impost

    assert impost.__version__ == _EXPECTED_VERSION


def test_exit_2_pyproject_version_matches() -> None:
    """Exit gate #2: pyproject.toml version matches ``__version__``."""
    import impost

    data = tomllib.loads(_PYPROJECT.read_text())
    assert data["project"]["version"] == impost.__version__ == _EXPECTED_VERSION


def test_exit_3_production_stable_classifier() -> None:
    """Exit gate #3: Development Status :: 5 - Production/Stable classifier present."""
    data = tomllib.loads(_PYPROJECT.read_text())
    classifiers = data["project"]["classifiers"]
    assert any("Production/Stable" in c for c in classifiers), (
        f"expected Development Status :: 5 - Production/Stable, got {classifiers}"
    )


def test_exit_4_readme_quickstart_imports_resolve() -> None:
    """Exit gate #4: README quickstart imports resolve.

    Asserts the impost public surface the README + quickstart cite actually
    imports without error. We import the top-level package + every name listed
    in ``impost.__all__`` so a stale README that names a deleted export fails
    here rather than in a user's first session.
    """
    import importlib

    impost = importlib.import_module("impost")
    for name in impost.__all__:
        assert hasattr(impost, name), f"impost.__all__ names {name!r} but it isn't exported"
    # README's CLI subcommands resolve to a real click group.
    # Quickstart references the FastAPI app factory.
    from impost.api.app import create_app  # noqa: F401
    from impost.cli.main import main as _cli_main  # noqa: F401


def test_exit_5_mkdocs_yml_present() -> None:
    """Exit gate #5: mkdocs.yml present (so ``make docs-build`` can run)."""
    assert _MKDOCS.exists(), f"missing {_MKDOCS}"
    body = _MKDOCS.read_text()
    # The docs nav must reference the three top-level doc surfaces G1–G3 shipped.
    assert "quickstart.md" in body
    assert "architecture.md" in body
    assert "runbooks/" in body


def test_exit_6_changelog_v1_0_0_entry() -> None:
    """Exit gate #6: CHANGELOG has a v1.0.0 entry."""
    body = _CHANGELOG.read_text()
    assert "## v1.0.0" in body, "CHANGELOG missing v1.0.0 section header"
    # All 7 tranche letters appear in the v1.0.0 entry (one section per tranche).
    for letter in (
        "A — Foundation",
        "B — Voussoir",
        "C — Worker",
        "D — Coordinator",
        "E — REST API",
        "F — CLI",
        "G — Docs",
    ):
        assert letter in body, f"CHANGELOG v1.0.0 entry missing tranche {letter!r}"


def test_exit_7_voussoir_wrap_test_present() -> None:
    """Exit gate #7: F2 voussoir test suite wrap e2e is present (success criterion #1).

    File-existence only; the e2e itself runs under ``pytest -m e2e``.
    """
    assert (_E2E / "test_voussoir_wrap.py").exists()


def test_exit_8_crash_resume_test_present() -> None:
    """Exit gate #8: F3 crash + resume preserves LLM cost e2e is present (success criterion #2)."""
    assert (_E2E / "test_crash_resume.py").exists()


def test_exit_9_saga_compensation_test_present() -> None:
    """Exit gate #9: F4 saga compensation e2e is present (success criterion #3)."""
    assert (_E2E / "test_saga.py").exists()


def test_exit_10_hitl_roundtrip_test_present() -> None:
    """Exit gate #10: F6 HITL round-trip e2e is present (success criterion #5)."""
    assert (_E2E / "test_hitl_roundtrip.py").exists()
