"""Rate limiting — in-process token-bucket middleware for the control plane.

A small, dependency-free limiter for single-tenant impost deployments. Each
client (keyed by remote IP by default) gets a token bucket that refills at a
fixed rate up to a burst capacity. Requests beyond the bucket receive
``429 Too Many Requests`` with a ``Retry-After`` header.

Design notes:

* **In-process** — buckets live in the API process's memory. For a multi-replica
  deployment you want a shared store (Redis) or a gateway (nginx/Kong); this
  module is intentionally the single-process building block.
* **Pure ASGI** — implemented as a pass-through ASGI middleware, not
  ``BaseHTTPMiddleware``, so streaming responses (the SSE ``/runs/{id}/events``
  endpoint) are never buffered.
* **Health endpoints exempt** — ``/healthz`` and ``/readyz`` are never rate
  limited so probes don't trip the limiter.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable

from pydantic import BaseModel, ConfigDict, Field, field_validator
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

_EXEMPT_PATHS = frozenset({"/healthz", "/readyz"})
_EVICT_AFTER_S = 60.0


class RateLimitConfig(BaseModel):
    """Token-bucket configuration. ``burst`` requests allowed immediately,
    refilling at ``requests_per_second``."""

    model_config = ConfigDict(frozen=True)

    requests_per_second: float = Field(gt=0.0)
    burst: int = Field(ge=1)

    @field_validator("burst", mode="before")
    @classmethod
    def _coerce_burst(cls, value: object) -> object:
        if isinstance(value, bool):
            raise ValueError("burst must be an integer, not a bool")
        return value


class TokenBucket:
    """A single refill-on-read token bucket."""

    def __init__(self, *, rate: float, burst: int, now: float) -> None:
        self._rate = rate
        self._capacity = float(burst)
        self._tokens = float(burst)
        self._last = now

    @property
    def last(self) -> float:
        return self._last

    def try_acquire(self, now: float) -> tuple[bool, float]:
        """Attempt to spend one token.

        Returns ``(allowed, retry_after)`` where ``retry_after`` is the number
        of seconds until a token is available when the request is denied (0.0
        when allowed).
        """
        elapsed = max(0.0, now - self._last)
        self._tokens = min(self._capacity, self._tokens + elapsed * self._rate)
        self._last = now
        if self._tokens >= 1.0:
            self._tokens -= 1.0
            return True, 0.0
        return False, (1.0 - self._tokens) / self._rate


class RateLimiter:
    """Async-safe collection of per-key token buckets."""

    def __init__(self, config: RateLimitConfig) -> None:
        self._config = config
        self._buckets: dict[str, TokenBucket] = {}
        self._lock = asyncio.Lock()
        self._last_evict = time.monotonic()

    async def acquire(self, key: str) -> tuple[bool, float]:
        now = time.monotonic()
        async with self._lock:
            self._evict_stale(now)
            bucket = self._buckets.get(key)
            if bucket is None:
                bucket = TokenBucket(
                    rate=self._config.requests_per_second,
                    burst=self._config.burst,
                    now=now,
                )
                self._buckets[key] = bucket
            return bucket.try_acquire(now)

    def _evict_stale(self, now: float) -> None:
        # Bound memory: drop buckets idle for longer than the eviction window.
        if now - self._last_evict < _EVICT_AFTER_S:
            return
        self._last_evict = now
        for key in list(self._buckets):
            if now - self._buckets[key].last > _EVICT_AFTER_S:
                del self._buckets[key]


KeyFunc = Callable[[Scope], str]


def _default_key(scope: Scope) -> str:
    client = scope.get("client")
    if client is not None and len(client) >= 1:
        return str(client[0])
    return "unknown"


class RateLimitMiddleware:
    """ASGI middleware that enforces a per-key token bucket.

    Non-HTTP scopes (lifespan, websocket) pass through untouched. Denied HTTP
    requests get a 429 JSON response without touching the downstream app.
    """

    def __init__(
        self,
        app: ASGIApp,
        *,
        limiter: RateLimiter,
        key_func: KeyFunc | None = None,
        exempt_paths: frozenset[str] = _EXEMPT_PATHS,
    ) -> None:
        self._app = app
        self._limiter = limiter
        self._key_func = key_func or _default_key
        self._exempt_paths = exempt_paths

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        path = scope.get("path", "")
        if path in self._exempt_paths:
            await self._app(scope, receive, send)
            return

        allowed, retry_after = await self._limiter.acquire(self._key_func(scope))
        if not allowed:
            response = JSONResponse(
                {"detail": "rate limit exceeded"},
                status_code=429,
                headers={"Retry-After": str(max(1, int(retry_after) + 1))},
            )
            await response(scope, receive, send)
            return

        await self._app(scope, receive, send)


__all__ = [
    "RateLimitConfig",
    "RateLimiter",
    "RateLimitMiddleware",
    "TokenBucket",
]
