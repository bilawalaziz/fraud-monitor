import base64
import hashlib
import json
import os
import re
from functools import cache
from pathlib import Path
from typing import Any

from fraud_review.handlers.http import VERDICT_SCOPE

PAGE = Path(__file__).resolve().parents[1] / "pages" / "confirm.html"


def _sha256(text: str) -> str:
    return "'sha256-" + base64.b64encode(hashlib.sha256(text.encode()).digest()).decode() + "'"


@cache
def page() -> tuple[str, dict[str, str]]:
    login_url = os.environ["LOGIN_URL"]
    config = {"login_url": login_url, "client_id": os.environ["CONFIRM_CLIENT_ID"]}
    config["scope"] = f"openid {VERDICT_SCOPE}"
    html = PAGE.read_text(encoding="utf-8").replace(
        "__CONFIG__", json.dumps(config).replace("<", "\\u003c")
    )
    (style,) = re.findall(r"<style>(.*?)</style>", html, re.S)
    (script,) = re.findall(r"<script>(.*?)</script>", html, re.S)
    csp = (
        f"default-src 'none'; script-src {_sha256(script)}; style-src {_sha256(style)}; "
        f"connect-src 'self' {login_url}; form-action 'none'; base-uri 'none'; "
        "frame-ancestors 'none'"
    )
    return html, {
        "content-type": "text/html; charset=utf-8",
        "content-security-policy": csp,
        # Never inside another page, such as an app a model drives.
        "x-frame-options": "DENY",
        "referrer-policy": "no-referrer",
        "cache-control": "no-store",
        "x-content-type-options": "nosniff",
    }


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    html, headers = page()
    return {"statusCode": 200, "headers": headers, "body": html}
