"""Worker pool process spawning + entrypoint behavior (impost C6)."""

from __future__ import annotations

import asyncio
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

from impost.worker import pool as pool_module
from impost.worker.pool import run_one_worker, spawn_pool


def test_spawn_pool_uses_spawn_context_and_starts_n_processes(tmp_path: Path) -> None:
    """spawn_pool uses multiprocessing.get_context('spawn') for cross-platform
    consistency, then starts exactly N processes and returns them."""
    registry_path = tmp_path / "impost.yaml"
    registry_path.write_text("agents: []\n")

    fake_ctx = MagicMock()
    fake_proc_cls = MagicMock()
    fake_proc_cls.side_effect = lambda **kwargs: MagicMock()
    fake_ctx.Process = fake_proc_cls

    with patch.object(
        pool_module.multiprocessing, "get_context", return_value=fake_ctx
    ) as get_ctx_mock:
        procs = spawn_pool(n=3, dsn="sqlite:///:memory:", registry_path=registry_path)

    # get_context called with "spawn" — pinned for cross-platform consistency
    get_ctx_mock.assert_called_once_with("spawn")
    assert len(procs) == 3
    assert fake_proc_cls.call_count == 3
    # Each started
    for p in procs:
        p.start.assert_called_once()  # type: ignore[attr-defined]
    # Names follow the impost-worker-{i} pattern
    names_passed = [call.kwargs["name"] for call in fake_proc_cls.call_args_list]
    assert names_passed == ["impost-worker-0", "impost-worker-1", "impost-worker-2"]


async def test_run_one_worker_loads_both_registries(tmp_path: Path) -> None:
    """run_one_worker loads AgentRegistry + LLMProviderRegistry from the same yaml
    and hands both to WorkerProcess.new."""
    registry_path = tmp_path / "impost.yaml"
    registry_path.write_text("agents: []\nllm_providers: []\n")

    fake_worker = MagicMock()
    fake_worker.worker_id = "w-test"
    fake_worker.register = AsyncMock()
    fake_worker.run_forever = AsyncMock()

    fake_storage = MagicMock()
    fake_storage.initialize = AsyncMock()
    fake_storage.close = AsyncMock()

    async def fake_liveness_loop(*, storage: object, stop: object, gateway: object = None) -> None:
        # No-op — real liveness_loop would block on stop.wait(); this
        # test's fake_worker.run_forever returns immediately without
        # setting stop, so we'd otherwise hit the 5s drain timeout.
        return None

    with (
        patch.object(pool_module, "build_storage", return_value=fake_storage),
        patch.object(pool_module.WorkerProcess, "new", return_value=fake_worker) as new_mock,
        patch.object(pool_module, "install_shutdown"),
        patch.object(pool_module, "run_reaper_when_leader", fake_liveness_loop),
    ):
        await run_one_worker(dsn="sqlite:///:memory:", registry_path=registry_path)

    new_mock.assert_called_once()
    kwargs = new_mock.call_args.kwargs
    # Both registries get passed through, both loaded from same yaml path
    assert "registry" in kwargs
    assert "llm_providers" in kwargs
    assert kwargs["registry"].__class__.__name__ == "AgentRegistry"
    assert kwargs["llm_providers"].__class__.__name__ == "LLMProviderRegistry"
    fake_storage.initialize.assert_awaited_once()
    fake_storage.close.assert_awaited_once()
    fake_worker.run_forever.assert_awaited_once()


async def test_run_one_worker_loads_tool_registry_from_yaml(tmp_path: Path) -> None:
    """run_one_worker loads the tool_registry from impost.yaml's tools section
    and passes it to WorkerProcess.new."""
    registry_path = tmp_path / "impost.yaml"
    registry_path.write_text(
        "agents: []\nllm_providers: []\n"
        "tools:\n"
        "  - name: search_docs\n"
        "    module: my_pkg.tools\n"
        "    attr: search_docs\n"
        "  - name: now\n"
        "    module: my_pkg.tools\n"
        "    attr: now_utc\n"
        "    cacheable: false\n"
    )

    fake_worker = MagicMock()
    fake_worker.worker_id = "w-test"
    fake_worker.register = AsyncMock()
    fake_worker.run_forever = AsyncMock()

    fake_storage = MagicMock()
    fake_storage.initialize = AsyncMock()
    fake_storage.close = AsyncMock()

    async def fake_liveness_loop(*, storage: object, stop: object, gateway: object = None) -> None:
        return None

    with (
        patch.object(pool_module, "build_storage", return_value=fake_storage),
        patch.object(pool_module.WorkerProcess, "new", return_value=fake_worker) as new_mock,
        patch.object(pool_module, "install_shutdown"),
        patch.object(pool_module, "run_reaper_when_leader", fake_liveness_loop),
    ):
        await run_one_worker(dsn="sqlite:///:memory:", registry_path=registry_path)

    kwargs = new_mock.call_args.kwargs
    assert "tool_registry" in kwargs
    tool_registry = kwargs["tool_registry"]
    assert tool_registry.names() == ["now", "search_docs"]
    assert tool_registry.lookup("now").cacheable is False
    assert tool_registry.lookup("search_docs").cacheable is True


async def test_run_one_worker_spawns_liveness_loop(tmp_path: Path) -> None:
    """run_one_worker creates a liveness_loop task alongside the claim loop,
    and both terminate cleanly on stop.set()."""
    registry_path = tmp_path / "impost.yaml"
    registry_path.write_text("agents: []\nllm_providers: []\n")

    # Patch storage, install_shutdown, and the worker's run_forever to
    # exit immediately (we just want to verify liveness was spawned).
    fake_storage = MagicMock()
    fake_storage.initialize = AsyncMock()
    fake_storage.close = AsyncMock()

    liveness_calls: list[dict[str, object]] = []

    async def fake_liveness_loop(
        *, storage: object, stop: asyncio.Event, gateway: object = None
    ) -> None:
        liveness_calls.append({"storage": storage, "stop": stop, "gateway": gateway})
        # Block until stop is set, then exit
        await stop.wait()

    # Patch build_storage to return our fake regardless of DSN.
    def fake_build_storage(dsn: str) -> object:
        return fake_storage

    fake_worker = MagicMock()
    fake_worker.worker_id = "test-worker"
    fake_worker.register = AsyncMock()

    async def fake_run_forever(stop: asyncio.Event) -> None:
        # Sets stop after 50ms to simulate shutdown signal
        await asyncio.sleep(0.05)
        stop.set()

    fake_worker.run_forever = fake_run_forever

    with (
        patch.object(pool_module, "build_storage", fake_build_storage),
        patch.object(pool_module, "install_shutdown", lambda stop: None),
        patch.object(pool_module, "run_reaper_when_leader", fake_liveness_loop),
        patch.object(pool_module.WorkerProcess, "new", return_value=fake_worker),
    ):
        await asyncio.wait_for(
            pool_module.run_one_worker(dsn="sqlite:///:memory:", registry_path=registry_path),
            timeout=5.0,
        )

    # liveness_loop was called with the storage + stop event
    assert len(liveness_calls) == 1
    assert liveness_calls[0]["storage"] is fake_storage
    # And the stop event was already set when liveness saw it (because
    # fake_run_forever set it).
    stop_event = liveness_calls[0]["stop"]
    assert isinstance(stop_event, asyncio.Event)
    assert stop_event.is_set()
    # Storage was closed in the finally block
    fake_storage.close.assert_awaited_once()
