"""SIGTERM-aware shutdown coordinator (impost C6).

Re-exports the neutral ``impost.shutdown`` helper so existing importers
keep working; the function lives in ``impost.shutdown`` so the standalone
coordinator can use it without pulling in the worker package.
"""

from __future__ import annotations

from impost.shutdown import install_shutdown

__all__ = ["install_shutdown"]
