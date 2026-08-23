"""impost auth — Principal + IKeyProvider + JWT verification.

Three operating modes wired via ``create_app``:

- ``create_app()`` (no key_provider): anonymous mode. Every request
  resolves to ``Principal(sub="anonymous")``; the Authorization header
  is ignored. Useful for local development and tests.

- ``create_app(key_provider=Mine())``: tokens verified if present,
  but a missing Authorization header still resolves to anonymous.
  Useful for gradual rollout where some clients haven't migrated.

- ``create_app(key_provider=Mine(), strict_auth=True)``: missing or
  invalid token returns 401 with WWW-Authenticate: Bearer.

impost ships NO concrete ``IKeyProvider`` implementations — operators
write their own (or wire a thin adapter around an existing key
provider like voussoir.a2a.keys.KeyProvider, AWS Cognito, Auth0, etc.).
The Protocol surface is small enough that a 5-line HMAC dev provider
is trivial; see ``tests/unit/auth/test_jwt.py`` for an example.
"""

from __future__ import annotations

from impost.auth.jwt import JWTVerificationError, verify_jwt
from impost.auth.protocol import (
    ANONYMOUS_PRINCIPAL_SUB,
    IKeyProvider,
    Principal,
)

__all__ = [
    "ANONYMOUS_PRINCIPAL_SUB",
    "IKeyProvider",
    "JWTVerificationError",
    "Principal",
    "verify_jwt",
]
