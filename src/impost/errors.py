# ruff: noqa: N818
"""Impost error hierarchy (impost A5).

ReplayInconsistency / WorkerShouldReleaseRun / FencingViolation are control-flow
signals rather than conventional errors -- the ``Error`` suffix is intentionally
omitted (mirrors the voussoir.a2a.errors precedent). The file-level N818 noqa
above suppresses the would-be lint complaint if/when ruff's N rules are enabled.
"""

from __future__ import annotations

from typing import Any


class ImpostError(Exception):
    """Base of all impost-domain exceptions. Catch this at app boundaries."""

    def __init__(self, message: str, *, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.details = details or {}


class StorageError(ImpostError):
    """Raised on persistence-layer failures (connection lost, constraint violation)."""


class ReplayInconsistency(ImpostError):
    """Raised when a step's args_hash mismatches the cached row during replay."""


class WorkerShouldReleaseRun(ImpostError):
    """Signal raised by the worker run loop to release the current run cleanly.

    Used for: requires_action checkpoints, graceful shutdown, and saga-handed-off
    runs. NOT a hard failure -- the run continues life in the queue.
    """


class FencingViolation(ImpostError):
    """Raised when a write rejects due to a stale fencing generation."""


class ToolDispatchError(ImpostError):
    """Raised when subprocess RPC fails to dispatch a tool."""


class PolicyDenied(ImpostError):
    """Raised when the policy engine denies an action (impost 4.4).

    Carries the deciding policy id + reason in ``details`` so the enforcement
    point can emit a ``policy_denied`` event without re-deriving them.
    """


class PolicyConfigError(ImpostError):
    """Raised on an invalid ``policy:`` section or unknown engine name."""
