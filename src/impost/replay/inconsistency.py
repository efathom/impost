"""ReplayInconsistency — re-export of the errors.py canonical class (impost C1).

Lives here so replay code can import `impost.replay.ReplayInconsistency`
without reaching into `impost.errors` from this package's namespace.
"""

from __future__ import annotations

from impost.errors import ReplayInconsistency

__all__ = ["ReplayInconsistency"]
