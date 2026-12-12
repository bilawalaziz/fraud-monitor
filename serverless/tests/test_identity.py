from datetime import UTC, datetime, timedelta
from typing import Any

import boto3
import pytest
from botocore.exceptions import ClientError
from conftest import REGION
from moto import mock_aws

from fraud_review.adapters.identity import AnalystSessions, traceable
from fraud_review.domain.errors import TransientError

SUB = "4f1c2a9e-1b2d-4c3e-8f00-0123456789ab"


class CountingSts:
    """Real STS calls on moto, counted."""

    def __init__(self, client: Any) -> None:
        self.client = client
        self.calls: list[dict[str, Any]] = []

    def assume_role(self, **kwargs: Any) -> Any:
        self.calls.append(kwargs)
        return self.client.assume_role(**kwargs)


@pytest.fixture
def sts() -> Any:
    with mock_aws():
        iam = boto3.client("iam", region_name=REGION)
        role = iam.create_role(RoleName="verdict-caller", AssumeRolePolicyDocument="{}")
        yield CountingSts(boto3.client("sts", region_name=REGION)), role["Role"]["Arn"]


@pytest.mark.parametrize(
    ("analyst", "ok"),
    [(SUB, True), ("a", False), ("has space", False), ("aws:x", False), ("x" * 257, False)],
)
def test_only_ids_sts_accepts_as_they_are_are_traceable(analyst: str, ok: bool) -> None:
    assert traceable(analyst) is ok


def test_session_carries_the_analyst_and_is_reused(sts: Any) -> None:
    counting, arn = sts
    sessions = AnalystSessions(arn, counting)  # type: ignore[arg-type]
    first = sessions.session(SUB)
    assert sessions.session(SUB) is first
    (call,) = counting.calls
    assert (call["SourceIdentity"], call["RoleSessionName"]) == (SUB, f"analyst-{SUB}")
    assert call["DurationSeconds"] == 900
    sessions.session("other-analyst")
    assert len(counting.calls) == 2


def test_session_is_renewed_before_it_expires(sts: Any) -> None:
    counting, arn = sts
    sessions = AnalystSessions(arn, counting)  # type: ignore[arg-type]
    sessions.session(SUB)
    sessions.session(SUB, now=datetime.now(UTC) + timedelta(minutes=14))
    assert len(counting.calls) == 2


def test_untraceable_ids_never_reach_sts(sts: Any) -> None:
    counting, arn = sts
    sessions = AnalystSessions(arn, counting)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        sessions.session("has space")
    assert counting.calls == []


class ThrottledSts:
    def assume_role(self, **kwargs: Any) -> Any:
        raise ClientError({"Error": {"Code": "Throttling", "Message": "slow"}}, "AssumeRole")


def test_sts_throttling_is_transient() -> None:
    sessions = AnalystSessions("arn:aws:iam::000000000000:role/x", ThrottledSts())  # type: ignore[arg-type]
    with pytest.raises(TransientError):
        sessions.session(SUB)
