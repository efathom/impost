"""Tool subprocess entry point — imports the registered callable, runs it, writes result.

Invoked as: python -m impost.tools.subprocess_main < request.json > result.json

Contract: the registered (module, attr) must point at a bare async callable
that accepts a single dict argument and returns either a Pydantic BaseModel,
a dict, or any object (repr fallback). impost itself does no framework-specific
unwrapping — wrapping decorated framework tools (voussoir, CrewAI, LangChain)
into this shape is the caller's responsibility, typically via a framework-specific
adapter that registers raw fns with impost.tools.ToolRegistry.
"""

from __future__ import annotations

import asyncio
import importlib
import json
import os
import sys
import traceback
from collections.abc import Mapping

from impost.tools.wire import DispatchRequest, DispatchResponse
from impost.wire.tools import ToolError, ToolInterrupt, ToolResult

RESUME_PAYLOAD_ENV = "IMPOST_RESUME_PAYLOAD"


def _extract_interrupt(exc: BaseException) -> ToolInterrupt | None:
    """Detect framework InterruptRequest exceptions by duck-typing.

    Avoids importing voussoir (or any agent framework) inside ``impost.tools``.
    """
    if type(exc).__name__ != "InterruptRequest":
        return None
    kind = getattr(exc, "kind", None)
    payload = getattr(exc, "payload", None)
    if not isinstance(kind, str) or not isinstance(payload, Mapping):
        return None
    return ToolInterrupt(kind=kind, payload=dict(payload))


async def _run() -> int:
    raw = sys.stdin.read()
    try:
        request = DispatchRequest.model_validate_json(raw)
    except Exception as exc:
        result = ToolResult(error=ToolError(code="malformed_request", message=str(exc)))
        sys.stdout.write(DispatchResponse(result=result.model_dump()).model_dump_json())
        return 2

    if request.resume_payload is not None:
        os.environ[RESUME_PAYLOAD_ENV] = json.dumps(request.resume_payload)
    else:
        os.environ.pop(RESUME_PAYLOAD_ENV, None)

    try:
        module = importlib.import_module(request.tool_module)
        callable_ = getattr(module, request.tool_name)
        outcome = await asyncio.wait_for(callable_(request.args_json), timeout=request.timeout_s)
        if hasattr(outcome, "model_dump"):
            value = outcome.model_dump(mode="json")
        elif isinstance(outcome, dict):
            value = outcome
        else:
            value = {"_repr": repr(outcome)}
        result = ToolResult(value=value)
    except TimeoutError:
        result = ToolResult(
            error=ToolError(
                code="timeout",
                message=f"tool exceeded {request.timeout_s}s",
                details={"timeout_s": request.timeout_s},
            )
        )
    except Exception as exc:
        interrupt = _extract_interrupt(exc)
        if interrupt is not None:
            result = ToolResult(interrupt=interrupt)
        else:
            result = ToolResult(
                error=ToolError(
                    code="tool_exception",
                    message=str(exc),
                    details={"traceback": traceback.format_exc()},
                )
            )

    try:
        serialized = DispatchResponse(result=result.model_dump(mode="json")).model_dump_json()
    except Exception as ser_exc:  # noqa: BLE001
        fallback = ToolResult(
            error=ToolError(
                code="serialization_error",
                message=f"tool result is not JSON-serializable: {ser_exc}",
            )
        )
        serialized = DispatchResponse(result=fallback.model_dump(mode="json")).model_dump_json()
    sys.stdout.write(serialized)
    return 0


def main() -> None:
    sys.exit(asyncio.run(_run()))


if __name__ == "__main__":
    main()
