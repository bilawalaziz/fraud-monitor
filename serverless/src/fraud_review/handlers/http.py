import base64
import json
from collections.abc import Mapping
from typing import Any

ANALYST_GROUP = "fraud-analysts"
# Only the confirm page's browser sign-in gets it; password sign-ins never carry custom scopes.
VERDICT_SCOPE = "fraud-review/verdicts.write"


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


def token_groups(event: Mapping[str, Any]) -> list[str] | None:
    """cognito:groups from the bearer token; the authorizer's flattening is undocumented."""
    header = str((event.get("headers") or {}).get("authorization", ""))
    token = header.split(" ", 1)[1] if header.lower().startswith("bearer ") else header
    parts = token.split(".")
    if len(parts) != 3:
        return None
    try:
        payload = json.loads(base64.urlsafe_b64decode(parts[1] + "=" * (-len(parts[1]) % 4)))
    except (ValueError, UnicodeDecodeError):
        return None
    if not isinstance(payload, dict) or payload.get("sub") != caller(event):
        return None
    groups = payload.get("cognito:groups")
    if isinstance(groups, list) and all(isinstance(g, str) for g in groups):
        return groups
    return None


def in_analyst_group(event: Mapping[str, Any]) -> bool:
    return ANALYST_GROUP in (token_groups(event) or [])


def has_scope(event: Mapping[str, Any], scope: str) -> bool:
    return scope in str(claim(event, "scope") or "").split()
