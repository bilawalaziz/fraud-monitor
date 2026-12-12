"""The approval page: a browser sign-in with the one scope that puts a ruleset live."""

import base64
import hashlib
import json
import re
from functools import cache
from pathlib import Path

from fastapi import APIRouter, HTTPException
from fastapi.responses import HTMLResponse

from app.analytics.auth import APPROVE_SCOPE
from app.core.config import settings

PAGE = Path(__file__).with_name("approve.html")

router = APIRouter()


def _sha256(text: str) -> str:
    return "'sha256-" + base64.b64encode(hashlib.sha256(text.encode()).digest()).decode() + "'"


@cache
def page(login_url: str, client_id: str) -> tuple[str, dict[str, str]]:
    config = {"login_url": login_url, "client_id": client_id, "scope": f"openid {APPROVE_SCOPE}"}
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
        "content-security-policy": csp,
        # Never inside another page, such as an app a model drives.
        "x-frame-options": "DENY",
        "referrer-policy": "no-referrer",
        "cache-control": "no-store",
        "x-content-type-options": "nosniff",
    }


@router.get("/analytics/rules/approve", include_in_schema=False)
def approve_page() -> HTMLResponse:
    if not (settings.rules_login_url and settings.rules_approve_client_id):
        raise HTTPException(404, "rule approval is not configured")
    html, headers = page(settings.rules_login_url.rstrip("/"), settings.rules_approve_client_id)
    return HTMLResponse(html, headers=headers)
