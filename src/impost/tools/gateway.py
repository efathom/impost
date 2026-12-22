"""ToolGateway — spawns a subprocess per dispatch, parses JSON result (impost B4)."""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import sys
from typing import Any

import structlog

from impost.auth.protocol import Principal
from impost.errors import PolicyDenied, ToolDispatchError
from impost.observability.otel import otel_span
from impost.policy.protocol import Effect, IPolicyEngine, PolicyRequest
from impost.tools.sandbox import ToolSandboxPolicy
from impost.tools.wire import DispatchRequest, DispatchResponse
from impost.wire.tools import ToolResult

DEFAULT_TIMEOUT_S = 300.0
DEFAULT_HANG_GRACE_S = 10.0
DEFAULT_KILL_GRACE_S = 5.0
MAX_ERROR_DETAIL_BYTES = 8192
MAX_STDOUT_BYTES = 16 * 1024 * 1024  # 16 MiB cap against OOM flooding
MAX_STDERR_BYTES = 1 * 1024 * 1024  # 1 MiB cap against OOM flooding

_LOG = structlog.get_logger(__name__)


def _kill_process_group(proc: asyncio.subprocess.Process) -> None:
    """Terminate the subprocess AND any grandchild processes in its session."""
    if proc.returncode is not None:
        return
    if hasattr(os, "killpg"):
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(proc.pid, signal.SIGKILL)
    with contextlib.suppress(ProcessLookupError):
        proc.kill()


async def _read_bounded(stream: asyncio.StreamReader | None, *, limit: int) -> tuple[bytes, bool]:
    """Read up to ``limit`` bytes from ``stream``, returning ``(data, exceeded)``."""
    if stream is None:
        return b"", False
    chunks: list[bytes] = []
    total = 0
    while True:
        chunk = await stream.read(65536)
        if not chunk:
            return b"".join(chunks), False
        total += len(chunk)
        if total > limit:
            return b"".join(chunks)[:limit], True
        chunks.append(chunk)


async def _communicate_bounded(
    proc: asyncio.subprocess.Process, *, payload: bytes
) -> tuple[bytes, bytes, bool, bool]:
    """Send stdin payload and stream-read stdout/stderr with hard memory caps."""
    if proc.stdin is not None:
        try:
            proc.stdin.write(payload)
            await proc.stdin.drain()
        except (BrokenPipeError, ConnectionResetError):
            pass
        finally:
            with contextlib.suppress(Exception):
                proc.stdin.close()
    stdout_task = asyncio.create_task(_read_bounded(proc.stdout, limit=MAX_STDOUT_BYTES))
    stderr_task = asyncio.create_task(_read_bounded(proc.stderr, limit=MAX_STDERR_BYTES))
    try:
        (stdout, stdout_exceeded), (stderr, stderr_exceeded) = await asyncio.gather(
            stdout_task, stderr_task
        )
        if stdout_exceeded or stderr_exceeded:
            _kill_process_group(proc)
        await proc.wait()
        return stdout, stderr, stdout_exceeded, stderr_exceeded
    finally:
        for task in (stdout_task, stderr_task):
            if not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task


class ToolGateway:
    """Per-tool subprocess RPC. v1 isolation = OS process + env policy."""

    def __init__(
        self,
        *,
        python_exe: str | None = None,
        default_timeout_s: float = DEFAULT_TIMEOUT_S,
        sandbox: ToolSandboxPolicy | None = None,
        policy: IPolicyEngine | None = None,
        policies: dict[str, ToolSandboxPolicy] | None = None,
    ) -> None:
        self._python_exe = python_exe or sys.executable
        self._default_timeout_s = default_timeout_s
        self._sandbox = sandbox or ToolSandboxPolicy()
        # Per-tool sandbox overrides, keyed by dispatch tool name; unlisted
        # tools fall back to the global sandbox policy.
        self._policies = policies or {}
        # P1-01 enforcement hook. None = no gate (pre-4.4 behaviour); the
        # worker wires the configured engine. Evaluation needs a principal,
        # so dispatches without one proceed un-gated (backward compatible).
        self._policy = policy

    async def dispatch(
        self,
        *,
        tool_module: str,
        tool_name: str,
        args_json: dict[str, Any],
        capability: str,
        timeout_s: float | None = None,
        principal: Principal | None = None,
        run_id: str | None = None,
        logical_tool_name: str | None = None,
        resume_payload: dict[str, Any] | None = None,
    ) -> ToolResult:
        effective_name = logical_tool_name or tool_name
        if self._policy is not None and principal is not None:
            try:
                decision = await self._policy.evaluate(
                    PolicyRequest(
                        principal=principal,
                        action="tool:invoke",
                        resource_type="tool",
                        resource_id=effective_name,
                        attributes={
                            "tool": {"capability": capability},
                            "run": {"id": run_id} if run_id is not None else {},
                        },
                    )
                )
            except NotImplementedError:
                raise
            except Exception as eval_exc:  # noqa: BLE001
                _LOG.error(
                    "tool_policy_evaluation_failed",
                    tool=effective_name,
                    error=str(eval_exc),
                )
                raise PolicyDenied(
                    f"policy evaluation error for {effective_name}; failing closed",
                    details={"tool": effective_name, "reason": "policy evaluation error"},
                ) from eval_exc
            if decision.effect is not Effect.allow:
                raise PolicyDenied(
                    f"policy denied tool:invoke for {effective_name}: {decision.reason}",
                    details={
                        "policy_id": decision.policy_id,
                        "reason": decision.reason,
                        "tool": effective_name,
                    },
                )
        effective_timeout = self._default_timeout_s if timeout_s is None else timeout_s
        request = DispatchRequest(
            tool_module=tool_module,
            tool_name=tool_name,
            args_json=args_json,
            capability=capability,
            timeout_s=effective_timeout,
            resume_payload=resume_payload,
        )
        sandbox = self._policies.get(effective_name, self._policies.get(tool_name, self._sandbox))
        with otel_span("impost.tool.subprocess", tool=effective_name, module=tool_module):
            proc = await asyncio.create_subprocess_exec(
                self._python_exe,
                "-m",
                "impost.tools.subprocess_main",
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=sandbox.apply(os.environ),
                start_new_session=True,
            )
            try:
                stdout, stderr, stdout_exceeded, stderr_exceeded = await asyncio.wait_for(
                    _communicate_bounded(proc, payload=request.model_dump_json().encode()),
                    timeout=effective_timeout + DEFAULT_HANG_GRACE_S,
                )
            except TimeoutError:
                _kill_process_group(proc)
                try:
                    await asyncio.wait_for(proc.wait(), timeout=DEFAULT_KILL_GRACE_S)
                except TimeoutError:
                    _LOG.error(
                        "tool_subprocess_unkillable",
                        pid=proc.pid,
                        tool=effective_name,
                    )
                raise ToolDispatchError(
                    f"tool subprocess hung past timeout for {effective_name}",
                    details={"timeout_s": effective_timeout},
                ) from None
            except asyncio.CancelledError:
                _kill_process_group(proc)
                with contextlib.suppress(TimeoutError, Exception):
                    await asyncio.wait_for(proc.wait(), timeout=DEFAULT_KILL_GRACE_S)
                raise
        if stdout_exceeded or stderr_exceeded:
            raise ToolDispatchError(
                f"tool subprocess output exceeded limit for {effective_name}",
                details={"stdout_exceeded": stdout_exceeded, "stderr_exceeded": stderr_exceeded},
            )
        if proc.returncode != 0 or not stdout:
            raise ToolDispatchError(
                f"tool subprocess exited {proc.returncode} for {tool_name}",
                details={"stderr": stderr[-MAX_ERROR_DETAIL_BYTES:].decode(errors="replace")},
            )
        try:
            response = DispatchResponse.model_validate_json(stdout)
        except Exception as exc:
            raise ToolDispatchError(
                f"malformed tool subprocess output for {tool_name}",
                details={
                    "raw_stdout": stdout[-MAX_ERROR_DETAIL_BYTES:].decode(errors="replace"),
                    "exc": str(exc),
                },
            ) from exc
        return ToolResult.model_validate(response.result)
