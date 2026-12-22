"""JWT verification using PyJWT (impost E8)."""

from __future__ import annotations

import jwt
import structlog
from jwt.exceptions import InvalidTokenError
from pydantic import ValidationError

from impost.auth.protocol import IKeyProvider, Principal
from impost.errors import ImpostError

_LOG = structlog.get_logger(__name__)

# Clock-skew tolerance (seconds) applied to exp/nbf/iat validation so
# small clock drift between the token issuer and impost doesn't reject
# otherwise-valid tokens.
JWT_LEEWAY_S = 30


class JWTVerificationError(ImpostError):
    """Raised when a bearer token fails JWT verification.

    Wraps PyJWT's InvalidTokenError + key-provider lookup failures into
    a single domain exception the API layer can map to 401. Inherits
    from :class:`ImpostError` so app-boundary handlers catching the
    common base type also catch auth failures.
    """


def verify_jwt(
    *,
    token: str,
    key_provider: IKeyProvider,
    audience: str | list[str] | None = None,
    issuer: str | None = None,
    require_exp: bool = True,
) -> Principal:
    """Verify a JWT bearer token and return the resolved Principal.

    Reads the token's ``kid`` header (if present) to ask the key
    provider for the matching key + algorithm, then verifies the
    signature + expiration via PyJWT. Returns a Principal built from
    the standard ``sub`` / ``iss`` / ``aud`` claims plus any extras.

    Raises JWTVerificationError on any verification failure.
    """
    try:
        # Read the header WITHOUT verifying to extract kid for key lookup.
        unverified_header = jwt.get_unverified_header(token)
    except InvalidTokenError as exc:
        raise JWTVerificationError(f"malformed JWT header: {exc}") from exc

    kid = unverified_header.get("kid")
    if kid is not None and not isinstance(kid, str):
        raise JWTVerificationError("malformed JWT header: kid must be a string")

    try:
        key, algorithm = key_provider.jwt_verification_key(kid=kid)
    except Exception as exc:  # noqa: BLE001
        _LOG.warning("jwt_key_provider_error", kid=kid, error=str(exc))
        raise JWTVerificationError("unable to resolve signing key") from exc

    required_claims = ["sub", "exp"] if require_exp else ["sub"]
    options: dict[str, object] = {
        "require": required_claims,
        "verify_aud": audience is not None,
        "verify_iss": issuer is not None,
    }
    try:
        payload = jwt.decode(
            token,
            key=key,
            algorithms=[algorithm],
            audience=audience,
            issuer=issuer,
            options=options,  # type: ignore[arg-type]
            leeway=JWT_LEEWAY_S,
        )
    except InvalidTokenError as exc:
        raise JWTVerificationError(f"token verification failed: {exc}") from exc

    sub = payload.pop("sub")
    iss = payload.pop("iss", None)
    aud = payload.pop("aud", None)
    try:
        return Principal(sub=sub, iss=iss, aud=aud, claims=payload)
    except ValidationError as exc:
        raise JWTVerificationError("token verification failed: malformed claims") from exc
