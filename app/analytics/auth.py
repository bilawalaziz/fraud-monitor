"""Cognito access tokens of fraud analysts, checked against the user pool's signing keys."""

from collections.abc import Callable
from dataclasses import dataclass
from functools import cache
from typing import Annotated, Any

import jwt
from fastapi import Depends, Header, HTTPException

from app.core.config import settings

SigningKey = Callable[[str], Any]
# Only the approval page's browser sign-in gets it; password sign-ins never carry custom scopes.
APPROVE_SCOPE = "fraud-review/rules.approve"


@dataclass(frozen=True)
class Analyst:
    sub: str
    username: str
    scopes: frozenset[str] = frozenset()


class TokenVerifier:
    def __init__(
        self, issuer: str, client_ids: frozenset[str], group: str, signing_key: SigningKey
    ) -> None:
        self._issuer = issuer
        self._client_ids = client_ids
        self._group = group
        self._signing_key = signing_key

    def verify(self, token: str) -> Analyst:
        try:
            claims = jwt.decode(
                token,
                self._signing_key(token),
                algorithms=["RS256"],
                issuer=self._issuer,
                # Cognito access tokens carry client_id instead of aud.
                options={"require": ["exp", "iss", "sub", "token_use", "client_id"]},
            )
        except jwt.PyJWTError as exc:
            raise _unauthorized(f"invalid token: {exc}") from exc
        if claims["token_use"] != "access":
            raise _unauthorized("an access token is required")
        if claims["client_id"] not in self._client_ids:
            raise _unauthorized("token from an untrusted client")
        groups = claims.get("cognito:groups")
        # A list check, so a string claim can't pass as a substring match.
        if not isinstance(groups, list) or self._group not in groups:
            raise HTTPException(403, f"requires membership of {self._group}")
        scope = claims.get("scope")
        return Analyst(
            sub=str(claims["sub"]),
            username=str(claims.get("username", "")),
            scopes=frozenset(scope.split() if isinstance(scope, str) else ()),
        )


def _unauthorized(detail: str) -> HTTPException:
    return HTTPException(401, detail, headers={"WWW-Authenticate": "Bearer"})


@cache
def get_verifier() -> TokenVerifier:
    issuer = settings.analytics_jwt_issuer.rstrip("/")
    keys = jwt.PyJWKClient(f"{issuer}/.well-known/jwks.json", cache_keys=True)
    clients = [*settings.analytics_jwt_client_ids.split(","), settings.rules_approve_client_id]
    return TokenVerifier(
        issuer,
        frozenset(c.strip() for c in clients if c.strip()),
        settings.analytics_group,
        lambda token: keys.get_signing_key_from_jwt(token).key,
    )


def require_analyst(
    verifier: Annotated[TokenVerifier, Depends(get_verifier)],
    authorization: Annotated[str | None, Header()] = None,
) -> Analyst:
    """Sync on purpose: FastAPI runs it in a thread, so a JWKS fetch doesn't block the loop."""
    scheme, _, token = (authorization or "").partition(" ")
    if scheme.lower() != "bearer" or not token:
        raise _unauthorized("a bearer token is required")
    return verifier.verify(token)
