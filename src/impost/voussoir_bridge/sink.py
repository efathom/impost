"""RuntimeSink — the bridge components write through this (impost B2)."""

from __future__ import annotations

import hashlib
import json
from typing import Any

from impost.auth.protocol import Principal
from impost.errors import FencingViolation, ReplayInconsistency
from impost.storage.protocol import EventRow, InterruptRow, IStorage, SagaRow, StepRow


def compute_args_hash(args: Any, *, canonicalize_scalar_lists: bool = False) -> str:
    """Stable hash of step inputs for replay identity.

    ``json.dumps(..., sort_keys=True)`` sorts dict keys recursively, so key
    order never affects the hash. List element order is preserved by default
    (``canonicalize_scalar_lists=False``), keeping the function
    backward-compatible with hashes already recorded in the ledger.

    Set ``canonicalize_scalar_lists=True`` to treat lists whose elements are
    all JSON scalars (str/int/float/bool/None) as order-insensitive — they are
    sorted before hashing, so semantically-identical unordered collections
    (tags, IDs, sets) hash identically. Lists containing dicts/objects (e.g.
    the ``messages`` chat list) always keep their element order — message order
    is semantically meaningful and must not be normalized. Use it for tool args
    whose list values are genuinely unordered; the opt-in keeps existing
    recorded hashes unchanged.
    """
    if canonicalize_scalar_lists:
        args = _canonicalize_json(args)
    serialized = json.dumps(args, default=str, sort_keys=True).encode()
    return hashlib.sha256(serialized).hexdigest()


def _canonicalize_json(value: Any) -> Any:
    """Recursively sort order-insensitive scalar lists; preserve everything else.

    Dicts keep their items (key order is handled by ``sort_keys=True``);
    lists of JSON scalars are treated as sets and sorted; lists containing
    dicts/objects (messages, function declarations) keep element order.
    """
    if isinstance(value, dict):
        return {k: _canonicalize_json(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        items = [_canonicalize_json(v) for v in value]
        if all(_is_json_scalar(v) for v in items):
            return sorted(items, key=lambda v: json.dumps(v, default=str, sort_keys=True))
        return items
    return value


def _is_json_scalar(value: Any) -> bool:
    return value is None or isinstance(value, (bool, int, float, str))


class RuntimeSink:
    """Single writer for bridge components. Owns the (run_id, generation) pair.

    Bridge components (B3 LLM provider, B5 executor, B6 telemetry + middleware)
    delegate all step writes, event appends, and idempotency-cache reads here.
    `heartbeat()` raises `FencingViolation` if the worker has been reclaimed.

    Replay-drift detection (impost 1.2): on a resumed run, the replay engine
    expects the k-th mediated call to short-circuit against the recorded step
    at that position. A cache miss whose recomputed args_hash diverges from a
    *completed* recorded step at the replay position is a genuine
    non-determinism (``ReplayInconsistency``) rather than forward progress —
    forward progress only ever happens *past* the initially-completed count.
    Pending (crashed mid-step) rows and non-cacheable tools are legitimate
    re-execution targets, so they never raise.
    """

    def __init__(
        self,
        *,
        storage: IStorage,
        run_id: str,
        expected_generation: int,
        resume_payload: dict[str, Any] | None = None,
        principal: Principal | None = None,
    ) -> None:
        self._storage = storage
        self._run_id = run_id
        self._gen = expected_generation
        # Operator output from the most recent HITL resume, or None on a first
        # claim. The worker reads it from storage before building the sink so
        # bridge components can hand it back to the agent that paused.
        self._resume_payload = resume_payload
        self._principal = principal
        # Number of mediated cache lookups this session (hits AND misses).
        # Every mediated call — chat/stream/invoke — consumes exactly one
        # replay position, so the counter stays aligned with the steps ledger
        # even across re-executions and non-cacheable tools.
        self._session_calls = 0
        # Completed step count at session start. Drift can only be a replay
        # signal at positions within this window — beyond it, misses are
        # forward progress.
        self._initial_completed_steps: int | None = None

    @property
    def run_id(self) -> str:
        return self._run_id

    @property
    def principal(self) -> Principal | None:
        """Resolved impost Principal for this run's owning thread, if any."""
        return self._principal

    @property
    def resume_payload(self) -> dict[str, Any] | None:
        """Operator output supplied by the last HITL resume, if any.

        ``None`` on a first claim, or when the run has never been paused. An
        agent that pauses via ``InterruptRequest`` reads this on the re-claim
        to decide whether the operator has already answered, instead of
        re-raising the same interrupt (which the worker's
        ``MAX_INTERRUPTS_PER_RUN`` guard eventually fails the run for).
        """
        return self._resume_payload

    async def start_step(
        self, *, kind: str, name: str, args_hash: str | None, input: dict[str, Any] | None
    ) -> StepRow:
        """Start a new step + return the full StepRow (id + seq + ...)."""
        return await self._storage.start_step(
            run_id=self._run_id,
            kind=kind,
            name=name,
            args_hash=args_hash,
            input=input,
            expected_generation=self._gen,
        )

    async def complete_step(self, *, step_id: str, output: dict[str, Any]) -> None:
        await self._storage.complete_step(step_id=step_id, output=output)

    async def fail_step(self, *, step_id: str, error: dict[str, Any]) -> None:
        await self._storage.fail_step(step_id=step_id, error=error)

    async def find_completed_step(self, *, kind: str, args_hash: str) -> StepRow | None:
        self._session_calls += 1
        step = await self._storage.find_completed_step(
            run_id=self._run_id,
            kind=kind,
            args_hash=args_hash,
        )
        if step is not None:
            return step
        await self._check_replay_drift(args_hash=args_hash)
        return None

    async def find_recorded_step(self, *, kind: str, args_hash: str) -> StepRow | None:
        """Look up a completed step WITHOUT consuming a replay position.

        ``find_completed_step`` doubles as the replay cursor: every call
        advances ``_session_calls`` so drift detection stays aligned with the
        step ledger. Callers that just need to read a recorded row — e.g. the
        executor recovering a ``step_seq`` to anchor a compensation on a cache
        hit — must not perturb that counter, so they use this instead.
        """
        return await self._storage.find_completed_step(
            run_id=self._run_id,
            kind=kind,
            args_hash=args_hash,
        )

    async def _check_replay_drift(self, *, args_hash: str) -> None:
        """Raise ``ReplayInconsistency`` if a completed step at the current replay
        position was recorded with a diverging args_hash (non-determinism)."""
        if self._initial_completed_steps is None:
            self._initial_completed_steps = await self._storage.count_completed_steps(
                run_id=self._run_id
            )
        position = self._session_calls
        if position > self._initial_completed_steps:
            return
        if hasattr(self._storage, "get_completed_step_at_position"):
            recorded = await self._storage.get_completed_step_at_position(
                run_id=self._run_id, position=position
            )
        else:
            recorded = await self._storage.get_step_at_seq(run_id=self._run_id, seq=position)
        if recorded is None or recorded.status != "completed":
            return
        if recorded.args_hash == args_hash:
            return
        raise ReplayInconsistency(
            f"replay inconsistency at step {position} of run {self._run_id}: "
            "recomputed args_hash diverges from the recorded step",
            details={
                "run_id": self._run_id,
                "step_seq": position,
                "step_kind": recorded.kind,
                "recorded_args_hash": recorded.args_hash,
                "recomputed_args_hash": args_hash,
            },
        )

    async def append_event(
        self, *, kind: str, payload: dict[str, Any], fenced: bool = True
    ) -> EventRow:
        return await self._storage.append_event(
            run_id=self._run_id,
            kind=kind,
            payload=payload,
            expected_generation=self._gen if fenced else None,
        )

    async def get_cached_tool_invocation(
        self, *, idempotency_key: str, args_hash: str, cacheable: bool = True
    ) -> dict[str, Any] | None:
        """Return the cached result for a tool invocation by idempotency key.

        ``cacheable=False`` (non-deterministic tools) still consumes a replay
        position but skips both the idempotency lookup and the drift check, so
        the tool always re-executes.
        """
        self._session_calls += 1
        if not cacheable:
            return None
        cached = await self._storage.get_tool_invocation(idempotency_key=idempotency_key)
        if cached is not None:
            return cached
        await self._check_replay_drift(args_hash=args_hash)
        return None

    async def record_tool_invocation(
        self,
        *,
        idempotency_key: str,
        step_seq: int,
        tool_name: str,
        args_hash: str,
        result: dict[str, Any],
    ) -> None:
        """Persist a tool invocation result keyed by idempotency_key for
        cross-process replay durability."""
        await self._storage.record_tool_invocation(
            idempotency_key=idempotency_key,
            run_id=self._run_id,
            step_seq=step_seq,
            tool_name=tool_name,
            args_hash=args_hash,
            result=result,
        )

    async def count_steps_so_far(self) -> int:
        """Return the number of steps already recorded for the current run.

        Used by middleware to seed its in-memory step counter on resume so
        Checkpoint.after_step_seq stays monotonic across worker restarts.
        """
        return await self._storage.count_steps(run_id=self._run_id)

    async def heartbeat(self) -> None:
        ok = await self._storage.heartbeat_run(
            run_id=self._run_id,
            expected_generation=self._gen,
        )
        if not ok:
            raise FencingViolation(
                f"fencing violation on run {self._run_id}",
                details={"run_id": self._run_id, "expected_generation": self._gen},
            )

    async def get_or_create_saga(self) -> SagaRow:
        """Return (creating if absent) the saga for the current run."""
        return await self._storage.get_or_create_saga(run_id=self._run_id)

    async def record_compensation(
        self,
        *,
        saga_id: str,
        step_seq: int,
        compensator: str,
        args: dict[str, Any],
    ) -> None:
        """Record a pending compensation row for a saga at a given step_seq."""
        await self._storage.record_compensation(
            saga_id=saga_id,
            step_seq=step_seq,
            compensator=compensator,
            args=args,
        )

    async def create_interrupt(self, *, kind: str, payload: dict[str, Any]) -> InterruptRow:
        """Persist a durable Interrupt row for the current run."""
        return await self._storage.create_interrupt(
            run_id=self._run_id,
            kind=kind,
            payload=payload,
            expected_generation=self._gen,
        )

    async def set_run_requires_action(self) -> bool:
        """Transition the current run to status='requires_action' (fenced).

        Returns False if fencing has been bumped (caller reclaimed). The
        middleware ignores the return — if reclaimed, the next heartbeat
        will raise FencingViolation and unwind.
        """
        return await self._storage.set_run_requires_action(
            run_id=self._run_id, expected_generation=self._gen
        )

    async def snapshot(self, *, after_step_seq: int, context_subset: dict[str, Any]) -> str | None:
        """Write a checkpoint snapshot for the current run.

        `after_step_seq` durably positions this checkpoint in the run's
        timeline for replay. `context_subset` is opaque to impost — callers
        serialize whatever AgentContext fields they want.

        Returns the new checkpoint id on success, or ``None`` if the run's
        fencing generation has been bumped (caller has been reclaimed by the
        coordinator). Raises ``LookupError`` if the run row no longer exists
        (shouldn't happen for an in-flight run; signals bug).
        """
        return await self._storage.write_checkpoint(
            run_id=self._run_id,
            expected_generation=self._gen,
            after_step_seq=after_step_seq,
            snapshot=context_subset,
        )
