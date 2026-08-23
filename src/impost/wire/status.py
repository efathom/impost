"""Run status enum + transition predicates (impost A2)."""

from __future__ import annotations

from enum import StrEnum

TERMINAL: frozenset[str] = frozenset({"completed", "failed", "cancelled"})


class RunStatus(StrEnum):
    queued = "queued"
    running = "running"
    requires_action = "requires_action"
    completed = "completed"
    failed = "failed"
    # RESERVED — no impost code path ever assigns this. ``cancel_run``
    # transitions straight to ``cancelled`` in a single status-guarded UPDATE.
    # The member exists because the OpenAI Assistants vocabulary the compat
    # router mirrors has it, and because a future cooperative cancel (signal
    # the worker, wait for it to unwind) would need the intermediate state.
    # It stays in RUN_NON_TERMINAL_STATUSES so that, if it is ever written,
    # the in-flight and reclaim predicates already treat it correctly.
    cancelling = "cancelling"
    cancelled = "cancelled"


# Statuses where a run is still actively progressing through the
# lifecycle. Used by /threads/{tid}/runs concurrency rejection (E5) so
# the API can 409 a second POST while a run is already in-flight on the
# same thread, and by future reclaim / saga logic that needs the same
# "not yet finished" predicate. ``cancelling`` is non-terminal — the
# eventual ``cancelled`` transition is what closes the lifecycle.
#
# ``RunStatus`` is a ``StrEnum``, so each element compares equal to its
# string value — these tuples flow into SQLAlchemy ``.in_(...)`` /
# ``.not_in(...)`` clauses without further conversion.
RUN_NON_TERMINAL_STATUSES: tuple[RunStatus, ...] = (
    RunStatus.queued,
    RunStatus.running,
    RunStatus.requires_action,
    RunStatus.cancelling,
)


# Statuses where the run has finished and won't transition further.
# Used by storage's status-guarded UPDATEs (cancel_run, etc.) and the
# /threads/{tid}/runs concurrency check (E5).
RUN_TERMINAL_STATUSES: tuple[RunStatus, ...] = (
    RunStatus.completed,
    RunStatus.failed,
    RunStatus.cancelled,
)


def is_terminal_status(status: RunStatus | str) -> bool:
    """Use this to check if a run can transition further."""
    return str(status) in TERMINAL
