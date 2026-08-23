"""IRuntimeHostable Protocol — voussoir's Agent satisfies it (impost B1)."""

from __future__ import annotations

import pytest

from impost.voussoir_bridge.hostable import IRuntimeHostable


def test_protocol_is_runtime_checkable():
    class Stub:
        name = "x"

        async def run(self, input, **kwargs): ...
        async def stream(self, input, **kwargs): ...

    assert isinstance(Stub(), IRuntimeHostable)


def test_voussoir_agent_satisfies_protocol():
    pytest.importorskip("voussoir")
    from voussoir import Agent, default_container

    agent = Agent(name="x", container=default_container())
    assert isinstance(agent, IRuntimeHostable)
