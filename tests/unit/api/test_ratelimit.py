"""Rate limiting — token bucket + ASGI middleware (control-plane hardening)."""

from __future__ import annotations

from collections.abc import AsyncIterator

import pytest
from httpx import ASGITransport, AsyncClient
from starlette.types import Receive, Scope, Send

from impost.api.ratelimit import (
    RateLimitConfig,
    RateLimiter,
    RateLimitMiddleware,
    TokenBucket,
)


def test_token_bucket_refills_and_denies_deterministically() -> None:
    bucket = TokenBucket(rate=1.0, burst=2, now=0.0)
    assert bucket.try_acquire(0.0) == (True, 0.0)
    assert bucket.try_acquire(0.0) == (True, 0.0)
    # Exhausted: denied, one second until next token.
    assert bucket.try_acquire(0.0) == (False, 1.0)
    # Half a second later: still denied, half a second to go.
    assert bucket.try_acquire(0.5) == (False, 0.5)
    # One full second later: one token refilled, allowed.
    assert bucket.try_acquire(1.0) == (True, 0.0)


async def test_rate_limiter_isolates_keys() -> None:
    limiter = RateLimiter(RateLimitConfig(requests_per_second=1.0, burst=1))
    assert (await limiter.acquire("a"))[0] is True
    assert (await limiter.acquire("a"))[0] is False
    assert (await limiter.acquire("b"))[0] is True


def test_rate_limit_config_rejects_bad_values() -> None:
    with pytest.raises(ValueError):
        RateLimitConfig(requests_per_second=0.0, burst=1)
    with pytest.raises(ValueError):
        RateLimitConfig(requests_per_second=1.0, burst=0)


async def _ok_app(scope: Scope, receive: Receive, send: Send) -> None:
    assert scope["type"] == "http"
    await send(
        {
            "type": "http.response.start",
            "status": 200,
            "headers": [(b"content-type", b"text/plain")],
        }
    )
    await send({"type": "http.response.body", "body": b"ok"})


@pytest.fixture
async def limited_client() -> AsyncIterator[AsyncClient]:
    app = RateLimitMiddleware(
        _ok_app,  # type: ignore[arg-type]
        limiter=RateLimiter(RateLimitConfig(requests_per_second=0.001, burst=1)),
    )
    transport = ASGITransport(app=app)  # type: ignore[arg-type]
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


async def test_middleware_returns_429_with_retry_after(
    limited_client: AsyncClient,
) -> None:
    first = await limited_client.get("/any")
    assert first.status_code == 200
    second = await limited_client.get("/any")
    assert second.status_code == 429
    assert second.headers.get("retry-after") is not None


async def test_middleware_exempts_health_endpoints(limited_client: AsyncClient) -> None:
    for _ in range(3):
        resp = await limited_client.get("/healthz")
        assert resp.status_code == 200
