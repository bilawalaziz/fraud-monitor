"""Helpers for API Gateway HTTP API (payload format 2.0) events."""

import base64
import json
from collections.abc import Mapping
from typing import Any


def response(status: int, body: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "statusCode": status,
        "headers": {"content-type": "application/json"},
        "body": json.dumps(body, default=str),
    }


def json_body(event: Mapping[str, Any]) -> Any:
    """The parsed JSON body. Raises ValueError when it is missing or not JSON."""
    raw = event.get("body") or ""
    if event.get("isBase64Encoded"):
        raw = base64.b64decode(raw).decode("utf-8")
    if not raw:
        raise ValueError("empty body")
    return json.loads(raw)


def caller(event: Mapping[str, Any]) -> str | None:
    """The `sub` claim the JWT authorizer verified, if any."""
    claims = event.get("requestContext", {}).get("authorizer", {}).get("jwt", {}).get("claims", {})
    sub = claims.get("sub")
    return str(sub) if sub else None
