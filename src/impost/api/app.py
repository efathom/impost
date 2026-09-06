"""FastAPI application factory (impost E1 + E8)."""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from importlib.metadata import PackageNotFoundError, version

from fastapi import APIRouter, FastAPI
from fastapi.responses import JSONResponse

from impost.api.auth import init_auth
from impost.api.compat.assistants import create_assistants_router
from impost.api.deps import get_storage, init_storage
from impost.api.ratelimit import RateLimitConfig, RateLimiter, RateLimitMiddleware
from impost.api.routes import agents, events, messages, runs, threads
from impost.auth.protocol import IKeyProvider


def _resolve_app_version() -> str:
    """Resolve the installed impost distribution version.

    Falls back to ``0.0.0+local`` when the package is not installed (e.g.
    running tests via a source tree without ``pip install -e .``).
    """
    try:
        return version("impost")
    except PackageNotFoundError:
        return "0.0.0+local"


def create_app(
    *,
    dsn: str | None = None,
    key_provider: IKeyProvider | None = None,
    strict_auth: bool = False,
    assistants_compat_default_agent_id: str | None = None,
    rate_limit: RateLimitConfig | None = None,
    extra_routers: Sequence[APIRouter] | None = None,
) -> FastAPI:
    """Build a FastAPI app with lifespan-managed storage + auth wiring.

    The lifespan initialises the storage handle from ``dsn`` on startup
    when provided; request handlers receive it via the ``StorageDep``
    dependency. When ``dsn`` is None, the lifespan assumes the caller
    has already invoked ``init_storage`` directly (this is the path
    integration tests take so they can pre-seed rows before the app
    starts handling requests).

    ``key_provider`` + ``strict_auth`` configure the E8 auth middleware:

    * ``key_provider=None`` (default): anonymous mode. Every request
      resolves to the ANONYMOUS_PRINCIPAL_SUB Principal — useful for
      local dev + tests that don't want to mint JWTs.
    * ``key_provider`` set + ``strict_auth=False``: JWT verified iff a
      Bearer token is present; missing token resolves to anonymous.
    * ``key_provider`` set + ``strict_auth=True``: missing or invalid
      tokens return 401.

    The /agents, /threads, /messages, /runs, /runs/{id}/events, cancel,
    replay, checkpoints, and /healthz endpoints are all wired here.

    ``assistants_compat_default_agent_id`` (impost F7): when set, mounts
    the OpenAI Assistants v2 compat router under /v1/threads/...
    bound to the given impost agent_id. The compat shim is documented
    in ``impost.api.compat.assistants`` -- it's a REST translator only,
    no voussoir / ctxforge dependencies. Leave as None to skip the mount
    entirely (default for all production + test paths that don't
    explicitly exercise the OpenAI SDK).

    ``rate_limit``: when set, enables an in-process token-bucket limiter
    (see ``impost.api.ratelimit``). Leave as None to disable (default).
    """
    if rate_limit is not None:
        limiter = RateLimiter(rate_limit)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:  # noqa: ARG001
        if dsn is not None:
            await init_storage(dsn)
        init_auth(key_provider=key_provider, strict=strict_auth)
        yield

    app = FastAPI(title="impost", version=_resolve_app_version(), lifespan=lifespan)

    if rate_limit is not None:
        app.add_middleware(RateLimitMiddleware, limiter=limiter)

    app.include_router(agents.router)
    app.include_router(threads.router)
    app.include_router(messages.router)
    app.include_router(runs.thread_runs_router)
    app.include_router(runs.runs_router)
    app.include_router(events.router)

    # Plugin routers (P0-ext): mounted after builtins so core paths keep
    # precedence on collision. Prefer distinct prefixes in plugin routers.
    for router in extra_routers or ():
        app.include_router(router)

    # OpenAI Assistants v2 compat shim (impost F7). Opt-in: only mounted
    # when a default agent id is provided so existing tests + deployments
    # don't surface the /v1/threads/... surface unintentionally. See
    # ``impost.api.compat.assistants`` for the divergence list.
    if assistants_compat_default_agent_id is not None:
        app.include_router(
            create_assistants_router(
                default_agent_id=assistants_compat_default_agent_id,
            )
        )

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz")
    async def readyz() -> JSONResponse:
        """Readiness probe: verifies storage connectivity.

        Returns 503 when storage is uninitialised or unreachable so an
        orchestrator can withhold traffic until the DB is reachable. The
        liveness probe (``/healthz``) stays cheap and DB-free.
        """
        try:
            storage = await get_storage()
        except RuntimeError:
            return JSONResponse(status_code=503, content={"status": "not_ready"})
        try:
            await storage.list_agents()
        except Exception:  # noqa: BLE001
            return JSONResponse(status_code=503, content={"status": "not_ready"})
        return JSONResponse(status_code=200, content={"status": "ready"})

    return app
