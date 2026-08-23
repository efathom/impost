"""impost CLI package (impost F1).

Exposes the Click ``cli`` group plus the ``main`` console-script entry
point. Subcommands live in sibling modules: ``serve``, ``worker``,
``admin``, ``init``, ``db``.
"""

from __future__ import annotations

from impost.cli.main import cli, main

__all__ = ["cli", "main"]
