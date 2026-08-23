"""impost voussoir bridge — runtime-mediated Container for voussoir Agents.

Test fixtures live in ``impost.voussoir_bridge.testing`` and are deliberately
NOT re-exported here. Importing them eagerly ran that module's ``@compensator``
and ``@tool`` decorators in every process that touched the bridge, so a
production worker booted with a fixture payment tool (``charge_card_tool``)
registered in the process-global saga registry — and an operator tool of the
same name then failed worker startup with a confusing re-registration error.
Import the fixtures directly from ``impost.voussoir_bridge.testing`` in tests.
"""

from __future__ import annotations

from voussoir.agent.interrupts import InterruptRequest

from impost.errors import WorkerShouldReleaseRun
from impost.voussoir_bridge.container import RuntimeBridge, build_runtime_container
from impost.voussoir_bridge.executor import RuntimeMediatedExecutor
from impost.voussoir_bridge.hostable import IRuntimeHostable
from impost.voussoir_bridge.llm import RuntimeMediatedLLMProvider
from impost.voussoir_bridge.middleware import RuntimeCheckpointMiddleware
from impost.voussoir_bridge.sink import RuntimeSink
from impost.voussoir_bridge.telemetry import RuntimeMediatedTelemetrySink

# Tuple of exception classes that signal "release the run cleanly without
# fail_run". The worker's ``execute_run`` catches this tuple.
#
# ``WorkerShouldReleaseRun`` is impost's explicit release signal --
# emitted by ``RuntimeCheckpointMiddleware.on_error`` on HITL pause and
# by future graceful-shutdown / saga-handoff paths.
#
# ``InterruptRequest`` is included because voussoir's
# ``_safe_hook_fanout`` (see voussoir/agent/agent.py) catches the
# ``Exception``-derived ``WorkerShouldReleaseRun`` our middleware raises
# in its ``on_error`` hook and merely logs it -- after fanout, voussoir
# re-raises the ORIGINAL loop exception (the InterruptRequest), bypassing
# the middleware's conversion. Treating both as release signals from the
# worker side closes that gap WITHOUT leaking ``voussoir.*`` imports into
# ``impost.worker`` (the bridge owns this boundary).
RELEASE_RUN_EXCEPTIONS: tuple[type[BaseException], ...] = (
    WorkerShouldReleaseRun,
    InterruptRequest,
)

__all__ = [
    "IRuntimeHostable",
    "RELEASE_RUN_EXCEPTIONS",
    "RuntimeBridge",
    "RuntimeCheckpointMiddleware",
    "RuntimeMediatedExecutor",
    "RuntimeMediatedLLMProvider",
    "RuntimeMediatedTelemetrySink",
    "RuntimeSink",
    "build_runtime_container",
]
