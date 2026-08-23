"""Pytest plugin: swap voussoir.testing.make_container for impost's shim (F2).

Lives inside the ``impost.voussoir_bridge`` package (not under ``tests/``) so it
can be loaded by a subprocess pytest invocation via
``-p impost.voussoir_bridge.pytest_plugin`` without putting impost's ``tests/``
directory on ``PYTHONPATH``. The latter is important: voussoir's own test suite
already has a top-level ``tests/`` package, and a colliding ``tests/`` from
impost on ``sys.path`` breaks voussoir's conftest discovery.
"""

from __future__ import annotations

import pytest

from impost.voussoir_bridge.testing import install_pytest_shim


def pytest_configure(config: pytest.Config) -> None:  # noqa: ARG001
    """Install the shim BEFORE collection so voussoir's lazy import resolves to the patch."""
    install_pytest_shim()
