"""install_shutdown wires SIGINT/SIGTERM -> asyncio.Event (impost C6)."""

from __future__ import annotations

import asyncio
import signal
from unittest.mock import MagicMock, patch

from impost.worker.shutdown import install_shutdown


async def test_install_shutdown_registers_both_signals() -> None:
    """SIGINT + SIGTERM both wire to stop.set()."""
    stop = asyncio.Event()
    fake_loop = MagicMock()
    fake_loop.add_signal_handler = MagicMock()

    with patch("asyncio.get_running_loop", return_value=fake_loop):
        install_shutdown(stop)

    # Both signals should have been registered
    assert fake_loop.add_signal_handler.call_count == 2
    registered_signals = {call.args[0] for call in fake_loop.add_signal_handler.call_args_list}
    assert registered_signals == {signal.SIGINT, signal.SIGTERM}

    # Each handler is stop.set (bound-method equality — fresh wrappers per access)
    for call in fake_loop.add_signal_handler.call_args_list:
        assert call.args[1] == stop.set


async def test_install_shutdown_swallows_notimplementederror() -> None:
    """Windows / restricted environments raise NotImplementedError — installer must not crash."""
    stop = asyncio.Event()
    fake_loop = MagicMock()
    fake_loop.add_signal_handler = MagicMock(side_effect=NotImplementedError)

    with patch("asyncio.get_running_loop", return_value=fake_loop):
        install_shutdown(stop)  # Must not raise

    # Both signals should have been attempted — per-iteration suppress placement.
    assert fake_loop.add_signal_handler.call_count == 2
