"""ToolGateway — spawns a subprocess per dispatch, parses JSON result (impost B4)."""

from __future__ import annotations

import asyncio
import os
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

_LOG = structlog.get_logger(__name__)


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
    ) -> ToolResult:
        if self._policy is not None and principal is not None:
            decision = await self._policy.evaluate(
                PolicyRequest(
                    principal=principal,
                    action="tool:invoke",
                    resource_type="tool",
                    resource_id=tool_name,
                    attributes={
                        "tool": {"capability": capability},
                        "run": {"id": run_id} if run_id is not None else {},
                    },
                )
            )
            if decision.effect is not Effect.allow:
                raise PolicyDenied(
                    f"policy denied tool:invoke for {tool_name}: {decision.reason}",
                    details={
                        "policy_id": decision.policy_id,
                        "reason": decision.reason,
                        "tool": tool_name,
                    },
                )
        request = DispatchRequest(
            tool_module=tool_module,
            tool_name=tool_name,
            args_json=args_json,
            capability=capability,
            timeout_s=timeout_s or self._default_timeout_s,
        )
        sandbox = self._policies.get(tool_name, self._sandbox)
        with otel_span("impost.tool.subprocess", tool=tool_name, module=tool_module):
            proc = await asyncio.create_subprocess_exec(
                self._python_exe,
                "-m",
                "impost.tools.subprocess_main",
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=sandbox.apply(os.environ),
            )
        try:
            stdout, stderr = await asyncio.wait_for(
                proc.communicate(request.model_dump_json().encode()),
                timeout=(timeout_s or self._default_timeout_s) + DEFAULT_HANG_GRACE_S,
            )
        except TimeoutError:
            proc.kill()
            # Reap the zombie so we don't leak a child PID after a hang.
            # If proc.wait() itself hangs (D-state, e.g. NFS/FUSE/syscall in
            # uninterruptible sleep), bound the wait so the worker can't be
            # frozen forever — log + leak the PID rather than the whole worker.
            try:
                await asyncio.wait_for(proc.wait(), timeout=DEFAULT_KILL_GRACE_S)
            except TimeoutError:
                _LOG.error(
                    "tool_subprocess_unkillable",
                    pid=proc.pid,
                    tool=tool_name,
                )
                # process is in D-state or pid was already reaped weirdly;
                # leak the PID rather than hang the worker
            raise ToolDispatchError(
                f"tool subprocess hung past timeout for {tool_name}",
                details={"timeout_s": timeout_s or self._default_timeout_s},
            ) from None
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
