"""JWT verification using PyJWT (impost E8)."""

from __future__ import annotations

import jwt
from jwt.exceptions import InvalidTokenError

from impost.auth.protocol import IKeyProvider, Principal
from impost.errors import ImpostError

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


def verify_jwt(*, token: str, key_provider: IKeyProvider) -> Principal:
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
    try:
        key, algorithm = key_provider.jwt_verification_key(kid=kid)
    except Exception as exc:
        raise JWTVerificationError(f"key provider rejected kid={kid!r}: {exc}") from exc

    try:
        # PyJWT validates exp, nbf, iat automatically + signature.
        # ``aud`` validation is skipped here: impost doesn't know which
        # audience the operator's tokens target. Callers that need
        # audience enforcement can inspect Principal.aud in their routes.
        payload = jwt.decode(
            token,
            key=key,
            algorithms=[algorithm],
            options={"require": ["sub"], "verify_aud": False},
            leeway=JWT_LEEWAY_S,
        )
    except InvalidTokenError as exc:
        raise JWTVerificationError(f"token verification failed: {exc}") from exc

    sub = payload.pop("sub")
    iss = payload.pop("iss", None)
    aud = payload.pop("aud", None)
    return Principal(sub=sub, iss=iss, aud=aud, claims=payload)
