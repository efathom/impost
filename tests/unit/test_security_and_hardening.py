"""Regression tests covering security, integrity, policy, and reliability fixes."""

from __future__ import annotations

import json
import shutil
import tempfile
import time
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import jwt
import pytest
from httpx import ASGITransport, AsyncClient
from pydantic import ValidationError

from impost.api.app import create_app
from impost.api.auth import reset_auth_for_tests
from impost.api.deps import get_storage, init_storage, reset_storage_for_tests
from impost.api.ratelimit import RateLimitConfig, RateLimiter
from impost.auth import JWTVerificationError, Principal, verify_jwt
from impost.cli.db import _build_config
from impost.logging_setup import configure_logging, get_logger
from impost.policy.attributes import build_namespace, resolve_attr
from impost.policy.cache import PolicyCache
from impost.policy.config import PolicyConfig
from impost.policy.operators import apply_operator
from impost.policy.protocol import Effect, PolicyRequest
from impost.policy.registry import register_policy_engine
from impost.policy.rules import RulesEngine, parse_rule
from impost.storage.factory import normalize_async_dsn, redact_dsn
from impost.storage.sqlite import SQLiteStorage
from impost.tools.sandbox import ToolSandboxPolicy, apply_env_policy
from tests._helpers import register_worker

_SECRET = "test-secret-padded-to-32-bytes!!!"


class _HMACKeyProvider:
    def jwt_verification_key(self, *, kid: str | None = None) -> tuple[str, str]:
        return _SECRET, "HS256"


def _token(sub: str, **extra: object) -> str:
    payload: dict[str, object] = {"sub": sub, "exp": int(time.time()) + 3600, **extra}
    return jwt.encode(payload, _SECRET, algorithm="HS256")


# --------------------------- Phase 1: Security ---------------------------


async def test_idempotency_key_is_scoped_per_thread_no_cross_tenant_idor() -> None:
    """Tenant B reusing Tenant A's idempotency_key must NOT receive Tenant A's run."""
    await reset_storage_for_tests()
    reset_auth_for_tests()
    tmpdir = tempfile.mkdtemp()
    dsn = f"sqlite+aiosqlite:///{Path(tmpdir) / 'idem.db'}"
    app = create_app(dsn=dsn, key_provider=_HMACKeyProvider(), strict_auth=True)
    try:
        async with (
            AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac,
            app.router.lifespan_context(app),
        ):
            ag = await ac.post(
                "/agents",
                json={"name": "a", "entry_point": "x:y", "version": "v1"},
                headers={"Authorization": f"Bearer {_token('alice')}"},
            )
            agent_id = ag.json()["id"]

            th_a = (
                await ac.post(
                    "/threads",
                    json={"agent_id": agent_id},
                    headers={"Authorization": f"Bearer {_token('alice')}"},
                )
            ).json()["id"]
            th_b = (
                await ac.post(
                    "/threads",
                    json={"agent_id": agent_id},
                    headers={"Authorization": f"Bearer {_token('bob')}"},
                )
            ).json()["id"]

            run_a = await ac.post(
                f"/threads/{th_a}/runs",
                json={"input": {"secret": "alice-data"}, "idempotency_key": "shared-key"},
                headers={"Authorization": f"Bearer {_token('alice')}"},
            )
            assert run_a.status_code == 201

            run_b = await ac.post(
                f"/threads/{th_b}/runs",
                json={"input": {"secret": "bob-data"}, "idempotency_key": "shared-key"},
                headers={"Authorization": f"Bearer {_token('bob')}"},
            )
            assert run_b.status_code == 201
            assert run_b.json()["id"] != run_a.json()["id"]
            assert run_b.json()["thread_id"] == th_b
            assert run_b.json()["input"] == {"secret": "bob-data"}
    finally:
        await reset_storage_for_tests()
        reset_auth_for_tests()
        shutil.rmtree(tmpdir, ignore_errors=True)


async def test_thread_principal_spoofing_rejected_and_default_owner_enforced() -> None:
    """POST /threads rejects mismatched principal.sub and defaults owner to caller."""
    await reset_storage_for_tests()
    reset_auth_for_tests()
    tmpdir = tempfile.mkdtemp()
    dsn = f"sqlite+aiosqlite:///{Path(tmpdir) / 'spoof.db'}"
    app = create_app(dsn=dsn, key_provider=_HMACKeyProvider(), strict_auth=True)
    try:
        async with (
            AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac,
            app.router.lifespan_context(app),
        ):
            ag = await ac.post(
                "/agents",
                json={"name": "a", "entry_point": "x:y", "version": "v1"},
                headers={"Authorization": f"Bearer {_token('alice')}"},
            )
            agent_id = ag.json()["id"]

            # Attempting to spoof bob while authenticated as alice -> 403.
            spoof = await ac.post(
                "/threads",
                json={"agent_id": agent_id, "principal": {"sub": "bob"}},
                headers={"Authorization": f"Bearer {_token('alice')}"},
            )
            assert spoof.status_code == 403

            # Omitting principal in strict mode still pins ownership to alice.
            created = await ac.post(
                "/threads",
                json={"agent_id": agent_id},
                headers={"Authorization": f"Bearer {_token('alice')}"},
            )
            assert created.status_code == 201
            tid = created.json()["id"]
            assert created.json()["principal"]["sub"] == "alice"

            # Bob cannot read alice's thread.
            bob_read = await ac.get(
                f"/threads/{tid}",
                headers={"Authorization": f"Bearer {_token('bob')}"},
            )
            assert bob_read.status_code == 403
    finally:
        await reset_storage_for_tests()
        reset_auth_for_tests()
        shutil.rmtree(tmpdir, ignore_errors=True)


async def test_app_auth_enforced_eagerly_without_lifespan() -> None:
    """Sub-app mount (without lifespan) must NOT fail open when strict_auth=True."""
    await reset_storage_for_tests()
    reset_auth_for_tests()
    tmpdir = tempfile.mkdtemp()
    dsn = f"sqlite+aiosqlite:///{Path(tmpdir) / 'nolife.db'}"
    try:
        await init_storage(dsn)
        app = create_app(dsn=None, key_provider=_HMACKeyProvider(), strict_auth=True)
        # Deliberately do NOT enter app.router.lifespan_context(app)
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
            resp = await ac.get("/agents")
            assert resp.status_code == 401
    finally:
        await reset_storage_for_tests()
        reset_auth_for_tests()
        shutil.rmtree(tmpdir, ignore_errors=True)


def test_sandbox_blocks_impost_dsn_case_insensitively_and_preserves_allowlisted_keys() -> None:
    env = {
        "PATH": "/usr/bin",
        "IMPOST_DSN": "postgresql+asyncpg://u:p@h/db",
        "impost_dsn": "postgresql+asyncpg://u:p@h/db",
        "PGPASSWORD": "secret",
        "database_url": "postgresql://u:p@h/db",
        "ANTHROPIC_API_KEY": "sk-ant-123",
    }
    block = apply_env_policy(env, ToolSandboxPolicy())
    assert block == {"PATH": "/usr/bin"}

    # Allowlist mode passes explicitly allowlisted tool credential while still
    # blocking IMPOST_DSN / IMPOST_SECRET_*.
    allow = apply_env_policy(
        env,
        ToolSandboxPolicy(env_allowlist=frozenset({"PATH", "ANTHROPIC_API_KEY", "IMPOST_DSN"})),
    )
    assert allow == {"PATH": "/usr/bin", "ANTHROPIC_API_KEY": "sk-ant-123"}

    # YAML typos fail loudly (extra="forbid").
    with pytest.raises(ValidationError):
        ToolSandboxPolicy.model_validate({"env_allow_list": ["PATH"]})


def test_dsn_redaction_normalization_and_db_percent_password(tmp_path: Path) -> None:
    secret_dsn = "postgresql+asyncpg://admin:p%40ssword!@db.internal:5432/impost"
    redacted = redact_dsn(secret_dsn)
    assert "p%40ssword!" not in redacted
    assert "db.internal" in redacted

    assert normalize_async_dsn("postgres://u:p@h/db") == "postgresql+asyncpg://u:p@h/db"
    assert normalize_async_dsn("postgresql://u:p@h/db") == "postgresql+asyncpg://u:p@h/db"
    assert normalize_async_dsn("sqlite:///x.db") == "sqlite+aiosqlite:///x.db"

    ini = tmp_path / "alembic.ini"
    ini.write_text("[alembic]\nscript_location = .\nsqlalchemy.url = sqlite:///:memory:\n")
    cfg = _build_config(dsn=secret_dsn, ini_path=ini)
    assert cfg.get_main_option("sqlalchemy.url") == secret_dsn
    assert cfg.attributes["sqlalchemy.url"] == secret_dsn


def test_jwt_rejects_exp_less_tokens_and_malformed_claims() -> None:
    no_exp = jwt.encode({"sub": "u1"}, _SECRET, algorithm="HS256")
    with pytest.raises(JWTVerificationError):
        verify_jwt(token=no_exp, key_provider=_HMACKeyProvider())

    bad_iss = jwt.api_jws.encode(
        json.dumps({"sub": "u1", "iss": 123, "exp": int(time.time()) + 60}).encode(),
        _SECRET,
        algorithm="HS256",
    )
    with pytest.raises(JWTVerificationError, match="malformed claims"):
        verify_jwt(token=bad_iss, key_provider=_HMACKeyProvider())


# --------------------------- Phase 2: State Integrity ---------------------------


async def test_replay_from_checkpoint_clones_tool_invocations() -> None:
    storage = SQLiteStorage(":memory:")
    await storage.initialize()
    try:
        ag, th, r1, r2 = str(uuid4()), str(uuid4()), str(uuid4()), str(uuid4())
        await storage.create_agent(
            id=ag, name="a", entry_point="x:y", version="v", config_path=None
        )
        await storage.create_thread(id=th, agent_id=ag, user_id=None, principal=None, metadata={})
        await storage.create_run(
            id=r1,
            thread_id=th,
            agent_id=ag,
            agent_version_pin="v",
            input=None,
            idempotency_key=None,
        )
        step = await storage.start_step(
            run_id=r1, kind="tool", name="charge", args_hash="h1", input={}
        )
        await storage.complete_step(step_id=step.id, output={"charged": True})
        await storage.record_tool_invocation(
            idempotency_key=f"{r1}:h1",
            run_id=r1,
            step_seq=step.seq,
            tool_name="charge",
            args_hash="h1",
            result={"charged": True},
        )
        cp = await storage.write_checkpoint(
            run_id=r1, expected_generation=0, after_step_seq=step.seq, snapshot={}
        )
        assert cp is not None

        await storage.replay_from_checkpoint(source_run_id=r1, checkpoint_id=cp, new_run_id=r2)
        cloned = await storage.get_tool_invocation(idempotency_key=f"{r2}:h1")
        assert cloned == {"charged": True}
    finally:
        await storage.close()


async def test_kill_worker_does_not_unpause_requires_action_runs() -> None:
    storage = SQLiteStorage(":memory:")
    await storage.initialize()
    try:
        ag, th, run_id = str(uuid4()), str(uuid4()), str(uuid4())
        await storage.create_agent(
            id=ag, name="a", entry_point="x:y", version="v", config_path=None
        )
        await storage.create_thread(id=th, agent_id=ag, user_id=None, principal=None, metadata={})
        await storage.create_run(
            id=run_id,
            thread_id=th,
            agent_id=ag,
            agent_version_pin="v",
            input=None,
            idempotency_key=None,
        )
        gen = await register_worker(storage, "w1")
        claimed = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen)
        assert claimed is not None
        await storage.set_run_requires_action(
            run_id=run_id, expected_generation=claimed.fencing_generation
        )

        reclaimed = await storage.kill_worker(worker_id="w1")
        assert reclaimed == 0
        row = await storage.get_run(run_id)
        assert row is not None and row.status == "requires_action"

        # Killed worker heartbeat with stale generation must be rejected.
        assert await storage.heartbeat_worker(worker_id="w1", expected_generation=gen) is False
    finally:
        await storage.close()


# --------------------------- Phase 3: Policy Engine ---------------------------


def test_policy_operators_and_registry_hardening() -> None:
    # not_in with non-container returns False (never matches everyone).
    assert apply_operator("not_in", present=True, actual="banned", expected="banned") is False
    # bool vs int coercion rejected.
    assert apply_operator("eq", present=True, actual=1, expected=True) is False
    assert apply_operator("ne", present=True, actual=1, expected=True) is True
    assert apply_operator("in", present=True, actual=1, expected=[True]) is False
    # unhashable actual against set does not raise TypeError.
    assert apply_operator("in", present=True, actual=["a"], expected={"a"}) is False
    # contains against dict does not match dict keys.
    assert (
        apply_operator("contains", present=True, actual={"admin": False}, expected="admin") is False
    )
    # exists requires bool.
    assert apply_operator("exists", present=True, actual="x", expected="false") is False

    # Parse-time validation catches malformed operator values.
    with pytest.raises(ValidationError):
        parse_rule(
            "effect: permit\nactions: ['*']\nwhen:\n"
            "  - {attr: principal.sub, op: not_in, value: banned}\n"
        )

    # build_namespace handles non-mapping resource and omits None optional fields.
    req = PolicyRequest(
        principal=Principal(sub="u1"),
        action="run:read",
        resource_type="run",
        attributes={"resource": None},
    )
    ns = build_namespace(req)
    assert resolve_attr("principal.iss", ns) == (False, None)
    assert resolve_attr("resource.id", ns) == (False, None)

    # Built-in engine names cannot be shadowed.
    with pytest.raises(ValueError, match="cannot shadow"):
        register_policy_engine("impost-rules", lambda _: RulesEngine())


async def test_policy_cache_fails_closed_before_start() -> None:
    storage = SQLiteStorage(":memory:")
    await storage.initialize()
    try:
        cache = PolicyCache(
            storage=storage,
            engine=RulesEngine(default_effect=Effect.allow),
            config=PolicyConfig(enabled=True, engine="impost-rules"),
        )
        decision = await cache.evaluate(
            PolicyRequest(principal=Principal(sub="u1"), action="tool:invoke", resource_type="tool")
        )
        assert decision.effect is Effect.deny
    finally:
        await storage.close()


# --------------------------- Phase 4: Reliability & Compat ---------------------------


async def test_sqlite_purge_before_respects_non_utc_offsets() -> None:
    storage = SQLiteStorage(":memory:")
    await storage.initialize()
    try:
        ag, th, run_id = str(uuid4()), str(uuid4()), str(uuid4())
        await storage.create_agent(
            id=ag, name="a", entry_point="x:y", version="v", config_path=None
        )
        await storage.create_thread(id=th, agent_id=ag, user_id=None, principal=None, metadata={})
        await storage.create_run(
            id=run_id,
            thread_id=th,
            agent_id=ag,
            agent_version_pin="v",
            input=None,
            idempotency_key=None,
        )
        gen = await register_worker(storage, "w1")
        claimed = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen)
        assert claimed is not None
        await storage.complete_run(
            run_id=run_id, expected_generation=claimed.fencing_generation, result={}
        )

        # 1 hour in the past expressed in UTC+05:00 — must NOT purge the fresh run.
        cutoff_plus5 = (datetime.now(tz=UTC) - timedelta(hours=1)).astimezone(
            timezone(timedelta(hours=5))
        )
        res = await storage.purge_before(before=cutoff_plus5, dry_run=False)
        assert res.runs == 0
    finally:
        await storage.close()


async def test_rate_limiter_bounds_max_keys() -> None:
    limiter = RateLimiter(RateLimitConfig(requests_per_second=10.0, burst=5, max_keys=3))
    for i in range(10):
        await limiter.acquire(f"ip-{i}")
    assert len(limiter._buckets) == 3


def test_logging_formats_tracebacks_logger_name_and_rejects_notset(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(ValueError, match="invalid log level"):
        configure_logging(level="NOTSET")

    configure_logging(level="INFO")
    log = get_logger("impost.test_logger")
    try:
        raise RuntimeError("kaboom-trace")
    except RuntimeError:
        log.error("failed_op", exc_info=True)
    captured = capsys.readouterr()
    record = json.loads(captured.err.strip().splitlines()[-1])
    assert record["logger"] == "impost.test_logger"
    assert "Traceback" in record["exception"]
    assert "kaboom-trace" in record["exception"]


async def test_compat_latest_prompt_works_past_50_messages_and_hydrates_required_action() -> None:
    await reset_storage_for_tests()
    reset_auth_for_tests()
    tmpdir = tempfile.mkdtemp()
    dsn = f"sqlite+aiosqlite:///{Path(tmpdir) / 'compat55.db'}"
    agent_id = "ag-55"
    app = create_app(dsn=dsn, assistants_compat_default_agent_id=agent_id)
    try:
        async with (
            AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac,
            app.router.lifespan_context(app),
        ):
            storage = await get_storage()
            await storage.create_agent(
                id=agent_id, name="c", entry_point="x:y", version="v1", config_path=None
            )
            tid = (await ac.post("/v1/threads", json={})).json()["id"]
            for i in range(55):
                await ac.post(
                    f"/v1/threads/{tid}/messages", json={"role": "user", "content": f"m{i}"}
                )

            # Default order=desc returns newest messages first + has_more=True.
            listed = (await ac.get(f"/v1/threads/{tid}/messages")).json()
            assert listed["has_more"] is True
            assert len(listed["data"]) == 20
            assert listed["data"][0]["content"][0]["text"]["value"] == "m54"

            # Run receives m54 (NOT stuck at m49).
            run_id = (
                await ac.post(f"/v1/threads/{tid}/runs", json={"assistant_id": agent_id})
            ).json()["id"]
            row = await storage.get_run(run_id)
            assert row is not None and row.input_json == {"input": "m54"}

            # Transition to requires_action and verify required_action hydration.
            gen = await register_worker(storage, "w1")
            claimed = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen)
            assert claimed is not None
            intr = await storage.create_interrupt(run_id=run_id, kind="approve", payload={"x": 1})
            await storage.set_run_requires_action(
                run_id=run_id, expected_generation=claimed.fencing_generation
            )
            fetched = (await ac.get(f"/v1/threads/{tid}/runs/{run_id}")).json()
            assert fetched["status"] == "requires_action"
            calls = fetched["required_action"]["submit_tool_outputs"]["tool_calls"]
            assert calls[0]["id"] == intr.id
            assert calls[0]["function"]["name"] == "approve"
    finally:
        await reset_storage_for_tests()
        reset_auth_for_tests()
        shutil.rmtree(tmpdir, ignore_errors=True)
