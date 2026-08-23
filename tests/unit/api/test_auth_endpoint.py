"""auth middleware integration — strict 401 / anonymous / 403 mismatch (impost E8)."""

from __future__ import annotations

import shutil
import tempfile
import time
from collections.abc import AsyncIterator
from pathlib import Path

import jwt
import pytest
from httpx import ASGITransport, AsyncClient

from impost.api.app import create_app
from impost.api.auth import reset_auth_for_tests
from impost.api.deps import reset_storage_for_tests

# 32+ chars to silence pyjwt's RFC 7518 §3.2 minimum-key-length warning.
_SECRET = "test-secret-padded-to-32-bytes!!!"


class _HMACKeyProvider:
    """Static HS256 key provider — mirrors tests/unit/auth/test_jwt.py."""

    def jwt_verification_key(self, *, kid: str | None = None) -> tuple[str, str]:
        return _SECRET, "HS256"


def _make_token(*, sub: str = "user-1") -> str:
    return jwt.encode(
        {"sub": sub, "exp": int(time.time()) + 3600},
        _SECRET,
        algorithm="HS256",
    )


async def _register_agent(client: AsyncClient) -> str:
    """Register an agent via /agents and return its id.

    /agents is auth-gated in strict mode (all resource routes require a
    principal), so the helper sends a valid bearer token.
    """
    resp = await client.post(
        "/agents",
        json={"name": "demo", "entry_point": "demo:m", "version": "v1"},
        headers={"Authorization": f"Bearer {_make_token(sub='user-1')}"},
    )
    return resp.json()["id"]


@pytest.fixture
async def strict_client() -> AsyncIterator[AsyncClient]:
    """Client with key_provider configured + strict_auth=True.

    Mirrors the threads/runs fixtures (tmpfile SQLite DSN, reset on
    entry/exit) plus the auth reset so module state can't leak between
    tests.
    """
    await reset_storage_for_tests()
    reset_auth_for_tests()
    tmpdir = tempfile.mkdtemp()
    db_path = Path(tmpdir) / "auth_strict.db"
    dsn = f"sqlite+aiosqlite:///{db_path}"
    app = create_app(dsn=dsn, key_provider=_HMACKeyProvider(), strict_auth=True)
    try:
        async with (
            AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac,
            app.router.lifespan_context(app),
        ):
            yield ac
    finally:
        await reset_storage_for_tests()
        reset_auth_for_tests()
        shutil.rmtree(tmpdir, ignore_errors=True)


@pytest.fixture
async def anonymous_client() -> AsyncIterator[AsyncClient]:
    """Client with NO key_provider (dev mode — anonymous Principal everywhere)."""
    await reset_storage_for_tests()
    reset_auth_for_tests()
    tmpdir = tempfile.mkdtemp()
    db_path = Path(tmpdir) / "auth_anon.db"
    dsn = f"sqlite+aiosqlite:///{db_path}"
    app = create_app(dsn=dsn)  # key_provider=None
    try:
        async with (
            AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac,
            app.router.lifespan_context(app),
        ):
            yield ac
    finally:
        await reset_storage_for_tests()
        reset_auth_for_tests()
        shutil.rmtree(tmpdir, ignore_errors=True)


async def test_strict_401_when_no_token(strict_client: AsyncClient) -> None:
    agent_id = await _register_agent(strict_client)
    response = await strict_client.post("/threads", json={"agent_id": agent_id})
    assert response.status_code == 401
    assert response.headers.get("WWW-Authenticate") == "Bearer"


async def test_strict_201_with_valid_token(strict_client: AsyncClient) -> None:
    agent_id = await _register_agent(strict_client)
    response = await strict_client.post(
        "/threads",
        json={"agent_id": agent_id},
        headers={"Authorization": f"Bearer {_make_token(sub='user-1')}"},
    )
    assert response.status_code == 201


async def test_dev_mode_anonymous_no_auth_required(anonymous_client: AsyncClient) -> None:
    """When key_provider=None, requests succeed without any token."""
    agent_id = await _register_agent(anonymous_client)
    response = await anonymous_client.post("/threads", json={"agent_id": agent_id})
    assert response.status_code == 201


async def test_strict_403_on_principal_mismatch(strict_client: AsyncClient) -> None:
    """A thread owned by user-A cannot have a run created by user-B."""
    agent_id = await _register_agent(strict_client)
    # Create a thread owned by user-A (also auth as user-A so the create
    # itself succeeds in strict mode).
    thread_resp = await strict_client.post(
        "/threads",
        json={"agent_id": agent_id, "principal": {"sub": "user-A"}},
        headers={"Authorization": f"Bearer {_make_token(sub='user-A')}"},
    )
    assert thread_resp.status_code == 201
    thread_id = thread_resp.json()["id"]

    # user-B tries to create a run on the thread
    run_resp = await strict_client.post(
        f"/threads/{thread_id}/runs",
        json={"input": {"input": "hi"}},
        headers={"Authorization": f"Bearer {_make_token(sub='user-B')}"},
    )
    assert run_resp.status_code == 403


async def test_create_thread_rejects_principal_without_sub(strict_client: AsyncClient) -> None:
    """A thread principal without 'sub' is rejected at create time so
    subsequent run-create auth checks have a stable key to compare."""
    agent_id = await _register_agent(strict_client)
    response = await strict_client.post(
        "/threads",
        json={
            "agent_id": agent_id,
            "user_id": None,
            "principal": {"user_id": "alice"},  # missing 'sub'
            "metadata": {},
        },
        headers={"Authorization": f"Bearer {_make_token(sub='user-1')}"},
    )
    assert response.status_code == 422
    assert "sub" in response.json()["detail"]


async def test_create_thread_rejects_principal_when_auth_disabled(
    anonymous_client: AsyncClient,
) -> None:
    """No key_provider configured → attaching a principal is a lie (no
    enforcement to back ownership) → 422 at create time. Closes the
    pre-refactor carve-out where dev mode silently let principal_json
    flow into rows that anyone could then access."""
    agent_id = await _register_agent(anonymous_client)
    response = await anonymous_client.post(
        "/threads",
        json={"agent_id": agent_id, "principal": {"sub": "alice"}},
    )
    assert response.status_code == 422
    assert "key_provider" in response.json()["detail"]


async def test_strict_401_on_agents_without_token(strict_client: AsyncClient) -> None:
    """POST /agents is auth-gated in strict mode (all resource routes 401)."""
    resp = await strict_client.post(
        "/agents",
        json={"name": "demo", "entry_point": "demo:m", "version": "v1"},
    )
    assert resp.status_code == 401


async def _setup_owned_run(strict_client: AsyncClient) -> tuple[str, str]:
    """Create an agent + user-A-owned thread + a run, returning (run_id, thread_id)."""
    agent_id = await _register_agent(strict_client)
    thread_resp = await strict_client.post(
        "/threads",
        json={"agent_id": agent_id, "principal": {"sub": "user-A"}},
        headers={"Authorization": f"Bearer {_make_token(sub='user-A')}"},
    )
    thread_id = thread_resp.json()["id"]
    run_resp = await strict_client.post(
        f"/threads/{thread_id}/runs",
        json={"input": {"input": "hi"}},
        headers={"Authorization": f"Bearer {_make_token(sub='user-A')}"},
    )
    return run_resp.json()["id"], thread_id


async def test_strict_401_on_run_get_without_token(strict_client: AsyncClient) -> None:
    """GET /runs/{id} requires auth in strict mode."""
    run_id, _ = await _setup_owned_run(strict_client)
    resp = await strict_client.get(f"/runs/{run_id}")
    assert resp.status_code == 401


async def test_strict_403_on_run_get_cross_principal(strict_client: AsyncClient) -> None:
    """A run owned by user-A cannot be read by user-B (IDOR guard)."""
    run_id, _ = await _setup_owned_run(strict_client)
    resp = await strict_client.get(
        f"/runs/{run_id}",
        headers={"Authorization": f"Bearer {_make_token(sub='user-B')}"},
    )
    assert resp.status_code == 403


async def test_strict_403_on_run_cancel_cross_principal(strict_client: AsyncClient) -> None:
    """A run owned by user-A cannot be cancelled by user-B."""
    run_id, _ = await _setup_owned_run(strict_client)
    resp = await strict_client.post(
        f"/runs/{run_id}/cancel",
        headers={"Authorization": f"Bearer {_make_token(sub='user-B')}"},
    )
    assert resp.status_code == 403


async def test_get_thread_requires_a_token_in_strict_mode(strict_client: AsyncClient) -> None:
    """GET /threads/{id} must 401 without a bearer token like every sibling route.

    Regression: this handler took only ``thread_id`` and ``storage`` — no
    ``CurrentPrincipal``. Auth is enforced per-route via that dependency, not
    by middleware, so its absence made the endpoint fully readable with no
    token even under ``strict_auth=True``.
    """
    agent_id = await _register_agent(strict_client)
    token = _make_token(sub="user-A")
    created = await strict_client.post(
        "/threads",
        json={"agent_id": agent_id, "principal": {"sub": "user-A"}},
        headers={"Authorization": f"Bearer {token}"},
    )
    thread_id = created.json()["id"]

    unauthenticated = await strict_client.get(f"/threads/{thread_id}")
    assert unauthenticated.status_code == 401
    assert unauthenticated.headers.get("WWW-Authenticate") == "Bearer"

    owner = await strict_client.get(
        f"/threads/{thread_id}", headers={"Authorization": f"Bearer {token}"}
    )
    assert owner.status_code == 200
    assert owner.json()["id"] == thread_id


async def test_get_thread_403s_another_principal(strict_client: AsyncClient) -> None:
    """A thread pinned to user-A must not be readable by user-B.

    The response body carries ``principal``, so an unguarded read leaked one
    tenant's claims to another.
    """
    agent_id = await _register_agent(strict_client)
    created = await strict_client.post(
        "/threads",
        json={"agent_id": agent_id, "principal": {"sub": "user-A"}},
        headers={"Authorization": f"Bearer {_make_token(sub='user-A')}"},
    )
    thread_id = created.json()["id"]

    intruder = await strict_client.get(
        f"/threads/{thread_id}",
        headers={"Authorization": f"Bearer {_make_token(sub='user-B')}"},
    )
    assert intruder.status_code == 403
    assert "principal" in intruder.json()["detail"]


async def test_agent_registration_rejects_anonymous_when_auth_is_configured(
    strict_client: AsyncClient,
) -> None:
    """/agents is a global namespace; registering needs an identity.

    Not RCE — workers resolve factories from impost.yaml, so a submitted
    entry_point is stored but never imported — but it is an unauthenticated
    control-plane mutation that can squat (name, version) pairs.
    """
    no_token = await strict_client.post(
        "/agents", json={"name": "squat", "entry_point": "x:y", "version": "v1"}
    )
    assert no_token.status_code == 401  # strict mode rejects at the dependency

    with_token = await strict_client.post(
        "/agents",
        json={"name": "legit", "entry_point": "x:y", "version": "v1"},
        headers={"Authorization": f"Bearer {_make_token(sub='user-1')}"},
    )
    assert with_token.status_code == 201


async def test_agent_registration_still_open_in_dev_mode(anonymous_client: AsyncClient) -> None:
    """With no key_provider there are no identities to check, so /agents stays open.

    Documented posture: in that configuration the control plane is a
    trusted-network-only surface.
    """
    resp = await anonymous_client.post(
        "/agents", json={"name": "dev", "entry_point": "x:y", "version": "v1"}
    )
    assert resp.status_code == 201
