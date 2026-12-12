"""RS256 tokens shaped like Cognito's, signed by a key made for the test run."""

import time
from typing import Any

import jwt
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import FastAPI

from app.analytics.auth import TokenVerifier, get_verifier
from app.analytics.router import router

ISSUER = "https://cognito-idp.eu-central-1.amazonaws.com/eu-central-1_test"
CLIENT = "review-api-client"
GROUP = "fraud-analysts"
KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
OTHER_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)


def token(key: rsa.RSAPrivateKey = KEY, **overrides: Any) -> str:
    now = int(time.time())
    claims = {
        "sub": "analyst-sub-1",
        "username": "analyst-1",
        "iss": ISSUER,
        "client_id": CLIENT,
        "token_use": "access",
        "cognito:groups": [GROUP],
        "iat": now,
        "exp": now + 600,
        **overrides,
    }
    return jwt.encode({k: v for k, v in claims.items() if v is not None}, key, algorithm="RS256")


def verifier() -> TokenVerifier:
    return TokenVerifier(ISSUER, frozenset({CLIENT}), GROUP, lambda _: KEY.public_key())


def analytics_app() -> FastAPI:
    app = FastAPI()
    app.include_router(router)
    app.dependency_overrides[get_verifier] = verifier
    return app
