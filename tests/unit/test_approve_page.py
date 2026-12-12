import base64
import hashlib
import json

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.analytics import approve
from app.analytics.auth import APPROVE_SCOPE
from app.core.config import settings

LOGIN = "https://fraud-review-1.auth.eu-central-1.amazoncognito.com"


def test_the_approval_page_cannot_be_framed_and_runs_only_its_own_script(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "rules_login_url", LOGIN + "/")
    monkeypatch.setattr(settings, "rules_approve_client_id", "approval-1")
    app = FastAPI()
    app.include_router(approve.router)

    resp = TestClient(app).get("/analytics/rules/approve?ruleset=2")

    assert resp.status_code == 200
    html = resp.text
    script = html.split("<script>", 1)[1].split("</script>", 1)[0]
    digest = base64.b64encode(hashlib.sha256(script.encode()).digest()).decode()
    csp = dict(d.strip().split(" ", 1) for d in resp.headers["content-security-policy"].split(";"))
    assert csp["script-src"] == f"'sha256-{digest}'"
    assert csp["frame-ancestors"] == "'none'" and resp.headers["x-frame-options"] == "DENY"
    assert csp["connect-src"] == f"'self' {LOGIN}"
    config = json.loads(html.split('id="config">', 1)[1].split("</script>", 1)[0])
    assert config == {
        "login_url": LOGIN,
        "client_id": "approval-1",
        "scope": f"openid {APPROVE_SCOPE}",
    }
