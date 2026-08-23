"""impost auth protocol — IKeyProvider + Principal (impost E8).

Framework-agnostic. The minimal surface impost's API layer needs from
any auth backend. Operators wire concrete IKeyProvider impls (voussoir's
KeyProvider, AWS Cognito, Auth0, static-key dev provider, etc.) at
``create_app(key_provider=...)`` time.
"""

from __future__ import annotations

from typing import Any, Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict

# Sentinel value the API layer uses when no key_provider is configured
# (anonymous dev mode).
ANONYMOUS_PRINCIPAL_SUB = "anonymous"


class Principal(BaseModel):
    """Resolved identity for an authenticated request.

    Minimal fields; the ``claims`` dict carries any extra JWT claims so
    routes can inspect operator-specific data (groups, tenant, etc.)
    without impost knowing the schema.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    sub: str  # subject — the identity (user id, agent id, service id)
    iss: str | None = None  # issuer
    # RFC 7519 §4.1.3 — ``aud`` may be a single StringOrURI or an array.
    aud: str | list[str] | None = None
    claims: dict[str, Any] = {}  # remaining JWT claims, opaque to impost


@runtime_checkable
class IKeyProvider(Protocol):
    """Marker protocol for JWT verification keys.

    impost's API layer requires only ``jwt_verification_key(...)``
    returning the key + algorithm. Concrete implementations may load
    keys from env vars, KMS, JWKS endpoints, etc.
    """

    def jwt_verification_key(self, *, kid: str | None = None) -> tuple[str | bytes, str]:
        """Return (key, algorithm) for verifying a JWT.

        ``key`` is the public key bytes (RSA/EC) or shared secret (HS*).
        ``algorithm`` is the JWT alg name (``RS256``, ``ES256``, ``HS256``, etc.).

        If ``kid`` is provided, return the key matching that key ID;
        otherwise return the default verification key.
        """
        ...
