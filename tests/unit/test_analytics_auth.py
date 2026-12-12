import time

import pytest
from fastapi.testclient import TestClient

from tests.tokens import OTHER_KEY, analytics_app, token, verifier


def test_analyst_access_token_names_the_analyst() -> None:
    analyst = verifier().verify(token())
    assert (analyst.sub, analyst.username) == ("analyst-sub-1", "analyst-1")


@pytest.mark.parametrize(
    ("authorization", "status"),
    [
        (None, 401),
        (f"Bearer {token(token_use='id')}", 401),
        (f"Bearer {token(client_id='some-other-app')}", 401),
        (f"Bearer {token(iss='https://cognito-idp.eu-central-1.amazonaws.com/other-pool')}", 401),
        (f"Bearer {token(exp=int(time.time()) - 60)}", 401),
        (f"Bearer {token(key=OTHER_KEY)}", 401),
        (f"Bearer {token(**{'cognito:groups': ['viewers']})}", 403),
        (f"Bearer {token(**{'cognito:groups': '[fraud-analysts]'})}", 403),
    ],
    ids=[
        "no-token",
        "id-token",
        "untrusted-client",
        "other-pool",
        "expired",
        "forged-signature",
        "not-an-analyst",
        "groups-as-a-string",
    ],
)
def test_requests_without_an_analyst_session_are_refused(
    authorization: str | None, status: int
) -> None:
    headers = {"Authorization": authorization} if authorization else {}
    resp = TestClient(analytics_app()).get("/analytics/stats", headers=headers)
    assert resp.status_code == status
    if status == 401:
        assert resp.headers["www-authenticate"] == "Bearer"
