"""POST /runs/{id}/cancel + GET /runs/{id}/checkpoints + POST /runs/{id}/replay (E7)."""

from __future__ import annotations

import shutil
import tempfile
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient

from impost.api.app import create_app
from impost.api.deps import reset_storage_for_tests
from tests._helpers import register_worker


@pytest.fixture
async def client() -> AsyncIterator[AsyncClient]:
    """ASGI-bound httpx client over a tmpfile SQLite DSN.

    Mirrors test_runs_endpoint.py: resets the module-singleton storage at
    both setup and teardown so test ordering can't leak rows; rmtree
    handles SQLite's -wal/-shm sidecars created by aiosqlite.
    """
    await reset_storage_for_tests()
    tmpdir = tempfile.mkdtemp()
    db_path = Path(tmpdir) / "cancel_replay.db"
    dsn = f"sqlite+aiosqlite:///{db_path}"
    app = create_app(dsn=dsn)
    try:
        async with (
            AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac,
            app.router.lifespan_context(app),
        ):
            yield ac
    finally:
        await reset_storage_for_tests()
        shutil.rmtree(tmpdir, ignore_errors=True)


async def _setup_thread_and_agent(client: AsyncClient) -> tuple[str, str]:
    agent_resp = await client.post(
        "/agents",
        json={"name": "demo", "entry_point": "demo:m", "version": "v1"},
    )
    agent_id = agent_resp.json()["id"]
    thread_resp = await client.post("/threads", json={"agent_id": agent_id})
    return agent_id, thread_resp.json()["id"]


# ------------------------- POST /runs/{id}/cancel -------------------------


async def test_cancel_run_returns_200_and_cancelled_status(client: AsyncClient) -> None:
    """Cancelling a queued run flips status to cancelled and bumps generation."""
    _, thread_id = await _setup_thread_and_agent(client)
    post = await client.post(f"/threads/{thread_id}/runs", json={"input": None})
    run_id = post.json()["id"]

    resp = await client.post(f"/runs/{run_id}/cancel")
    assert resp.status_code == 200
    body = resp.json()
    assert body["id"] == run_id
    assert body["status"] == "cancelled"
    assert body["finished_at"] is not None
    assert body["requires_action"] is None


async def test_cancel_run_unknown_returns_404(client: AsyncClient) -> None:
    resp = await client.post("/runs/no-such-run/cancel")
    assert resp.status_code == 404
    assert resp.json()["detail"] == "run not found"


async def test_cancel_run_already_completed_returns_409(client: AsyncClient) -> None:
    """A run that's already in a terminal state cannot be cancelled (409)."""
    _, thread_id = await _setup_thread_and_agent(client)
    post = await client.post(f"/threads/{thread_id}/runs", json={"input": None})
    run_id = post.json()["id"]

    # Drive the run to terminal out-of-band (no worker in the unit-test scope).
    from impost.api.deps import get_storage

    storage = await get_storage()
    gen = await register_worker(storage, "w1")
    claimed = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen)
    assert claimed is not None
    ok = await storage.complete_run(run_id=run_id, expected_generation=1, result={"output": "done"})
    assert ok

    resp = await client.post(f"/runs/{run_id}/cancel")
    assert resp.status_code == 409
    assert resp.json()["detail"] == "run already terminal"


async def test_cancel_run_is_idempotent_via_409(client: AsyncClient) -> None:
    """Re-cancelling an already-cancelled run surfaces 409, not 500."""
    _, thread_id = await _setup_thread_and_agent(client)
    post = await client.post(f"/threads/{thread_id}/runs", json={"input": None})
    run_id = post.json()["id"]

    first = await client.post(f"/runs/{run_id}/cancel")
    assert first.status_code == 200
    second = await client.post(f"/runs/{run_id}/cancel")
    assert second.status_code == 409


# ---------------------- GET /runs/{id}/checkpoints ----------------------


async def test_list_checkpoints_empty_when_none(client: AsyncClient) -> None:
    _, thread_id = await _setup_thread_and_agent(client)
    post = await client.post(f"/threads/{thread_id}/runs", json={"input": None})
    run_id = post.json()["id"]

    resp = await client.get(f"/runs/{run_id}/checkpoints")
    assert resp.status_code == 200
    assert resp.json() == []


async def test_list_checkpoints_unknown_run_returns_empty_200(
    client: AsyncClient,
) -> None:
    """Read-only inspection surface: unknown run -> [], not 404."""
    resp = await client.get("/runs/no-such-run/checkpoints")
    assert resp.status_code == 200
    assert resp.json() == []


async def test_list_checkpoints_returns_oldest_first(client: AsyncClient) -> None:
    _, thread_id = await _setup_thread_and_agent(client)
    post = await client.post(f"/threads/{thread_id}/runs", json={"input": None})
    run_id = post.json()["id"]

    # Drive a claim so we own the fencing generation, then write 3 checkpoints.
    from impost.api.deps import get_storage

    storage = await get_storage()
    gen = await register_worker(storage, "w1")
    claimed = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen)
    assert claimed is not None
    for seq, payload in [(5, {"a": 1}), (15, {"b": 2}), (10, {"c": 3})]:
        cp = await storage.write_checkpoint(
            run_id=run_id,
            expected_generation=claimed.fencing_generation,
            after_step_seq=seq,
            snapshot=payload,
        )
        assert cp is not None

    resp = await client.get(f"/runs/{run_id}/checkpoints")
    assert resp.status_code == 200
    body = resp.json()
    assert [c["after_step_seq"] for c in body] == [5, 10, 15]
    # snapshot_json on the row maps to ``snapshot`` on the wire.
    assert body[0]["snapshot"] == {"a": 1}
    assert body[1]["snapshot"] == {"c": 3}
    assert body[2]["snapshot"] == {"b": 2}


# ------------------------- POST /runs/{id}/replay -------------------------


async def test_replay_run_returns_201_with_new_run(client: AsyncClient) -> None:
    """Replay creates a queued clone with the same thread / agent / pin."""
    _, thread_id = await _setup_thread_and_agent(client)
    post = await client.post(f"/threads/{thread_id}/runs", json={"input": {"q": "hello"}})
    source_run_id = post.json()["id"]

    # Claim + write a checkpoint to anchor the replay at.
    from impost.api.deps import get_storage

    storage = await get_storage()
    gen = await register_worker(storage, "w1")
    claimed = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen)
    assert claimed is not None
    cp_id = await storage.write_checkpoint(
        run_id=source_run_id,
        expected_generation=claimed.fencing_generation,
        after_step_seq=0,
        snapshot={"agent_name": "demo", "step_count": 0},
    )
    assert cp_id is not None

    # A thread carries at most one non-terminal run, and the fork lands on the
    # source's thread — so the source must be cleared first.
    assert (await client.post(f"/runs/{source_run_id}/cancel")).status_code == 200

    resp = await client.post(
        f"/runs/{source_run_id}/replay",
        json={"from_checkpoint_id": cp_id},
    )
    assert resp.status_code == 201
    body = resp.json()
    assert body["id"] != source_run_id
    assert body["thread_id"] == thread_id
    assert body["status"] == "queued"
    assert body["agent_version_pin"] == "v1"  # inherited from source's pin
    assert body["input"] == {"q": "hello"}
    assert body["last_checkpoint_id"] is not None
    assert body["last_checkpoint_id"] != cp_id  # clone has its own checkpoint row


async def test_replay_unknown_run_returns_404(client: AsyncClient) -> None:
    resp = await client.post(
        "/runs/no-such-run/replay",
        json={"from_checkpoint_id": "irrelevant"},
    )
    assert resp.status_code == 404
    assert resp.json()["detail"] == "run not found"


async def test_replay_unknown_checkpoint_returns_404(client: AsyncClient) -> None:
    """Source run exists but the checkpoint id does not -> 404."""
    _, thread_id = await _setup_thread_and_agent(client)
    post = await client.post(f"/threads/{thread_id}/runs", json={"input": None})
    run_id = post.json()["id"]
    assert (await client.post(f"/runs/{run_id}/cancel")).status_code == 200

    resp = await client.post(
        f"/runs/{run_id}/replay",
        json={"from_checkpoint_id": "no-such-checkpoint"},
    )
    assert resp.status_code == 404
    assert "not found" in resp.json()["detail"]


async def test_replay_with_cross_run_checkpoint_returns_422(
    client: AsyncClient,
) -> None:
    """Checkpoint belongs to a different run -> 422 (semantic error)."""
    # Seed two distinct agents + threads so the uniq(name, version) constraint
    # on agents doesn't trip — the helper always names the agent "demo".
    agent_a = (
        await client.post(
            "/agents",
            json={"name": "agent-a", "entry_point": "a:m", "version": "v1"},
        )
    ).json()["id"]
    agent_b = (
        await client.post(
            "/agents",
            json={"name": "agent-b", "entry_point": "b:m", "version": "v1"},
        )
    ).json()["id"]
    thread_a = (await client.post("/threads", json={"agent_id": agent_a})).json()["id"]
    thread_b = (await client.post("/threads", json={"agent_id": agent_b})).json()["id"]

    post_a = await client.post(f"/threads/{thread_a}/runs", json={"input": None})
    run_a = post_a.json()["id"]
    post_b = await client.post(f"/threads/{thread_b}/runs", json={"input": None})
    run_b = post_b.json()["id"]

    from impost.api.deps import get_storage

    storage = await get_storage()
    # Claim run_a's gen=1 and write a checkpoint anchored to run_a. The
    # second run stays queued — we don't need to claim it for the test;
    # we just need a target run distinct from the checkpoint's run.
    gen_claimed_a = await register_worker(storage, "wa")
    claimed_a = await storage.claim_next_queued_run(
        worker_id="wa", expected_generation=gen_claimed_a
    )
    assert claimed_a is not None and claimed_a.id == run_a
    cp_a = await storage.write_checkpoint(
        run_id=run_a,
        expected_generation=claimed_a.fencing_generation,
        after_step_seq=1,
        snapshot={},
    )
    assert cp_a is not None
    assert run_b != run_a
    # Clear run_b's thread so the in-flight guard doesn't mask the 422 we
    # are actually asserting on.
    assert (await client.post(f"/runs/{run_b}/cancel")).status_code == 200

    # Try to replay run_b using run_a's checkpoint.
    resp = await client.post(
        f"/runs/{run_b}/replay",
        json={"from_checkpoint_id": cp_a},
    )
    assert resp.status_code == 422
    assert "does not belong" in resp.json()["detail"]


async def test_replay_rejects_extra_field(client: AsyncClient) -> None:
    """ReplayFromCheckpointRequest forbids unknown keys (422)."""
    _, thread_id = await _setup_thread_and_agent(client)
    post = await client.post(f"/threads/{thread_id}/runs", json={"input": None})
    run_id = post.json()["id"]

    resp = await client.post(
        f"/runs/{run_id}/replay",
        json={"from_checkpoint_id": "x", "bogus": "y"},
    )
    assert resp.status_code == 422


async def test_replay_rejects_while_thread_has_run_in_flight(client: AsyncClient) -> None:
    """Forking onto a thread that already has a live run -> 409.

    The clone lands on the source's thread, so allowing this would put two
    non-terminal runs on one thread — the state POST /threads/{tid}/runs
    rejects — with both executing against ``session_id = thread_id``.
    """
    _, thread_id = await _setup_thread_and_agent(client)
    post = await client.post(f"/threads/{thread_id}/runs", json={"input": None})
    run_id = post.json()["id"]

    from impost.api.deps import get_storage

    storage = await get_storage()
    gen = await register_worker(storage, "w-inflight")
    claimed = await storage.claim_next_queued_run(worker_id="w-inflight", expected_generation=gen)
    assert claimed is not None
    cp_id = await storage.write_checkpoint(
        run_id=run_id,
        expected_generation=claimed.fencing_generation,
        after_step_seq=0,
        snapshot={},
    )
    assert cp_id is not None

    # Source is still `running` — the fork must be refused.
    resp = await client.post(f"/runs/{run_id}/replay", json={"from_checkpoint_id": cp_id})
    assert resp.status_code == 409
    assert resp.json()["detail"]["code"] == "run_in_progress"
    assert resp.json()["detail"]["current_run_id"] == run_id

    # After cancelling the source the same fork succeeds.
    assert (await client.post(f"/runs/{run_id}/cancel")).status_code == 200
    ok = await client.post(f"/runs/{run_id}/replay", json={"from_checkpoint_id": cp_id})
    assert ok.status_code == 201
    assert ok.json()["thread_id"] == thread_id
