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
    """Raises ValueError when the body is missing or not JSON."""
    raw = event.get("body") or ""
    if event.get("isBase64Encoded"):
        raw = base64.b64decode(raw).decode("utf-8")
    if not raw:
        raise ValueError("empty body")
    return json.loads(raw)


def claim(event: Mapping[str, Any], name: str) -> Any:
    """A claim verified by the JWT authorizer."""
    claims = event.get("requestContext", {}).get("authorizer", {}).get("jwt", {}).get("claims", {})
    return claims.get(name)


def caller(event: Mapping[str, Any]) -> str | None:
    """The `sub` claim verified by the JWT authorizer."""
    sub = claim(event, "sub")
    return str(sub) if sub else None
