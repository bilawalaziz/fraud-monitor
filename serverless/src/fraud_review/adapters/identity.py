"""Role sessions with the analyst as source identity, so CloudTrail names the analyst."""

from __future__ import annotations

import re
from collections import OrderedDict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import boto3
from botocore.exceptions import ClientError

from fraud_review.adapters.aws_errors import raise_if_transient

if TYPE_CHECKING:
    from mypy_boto3_sts import STSClient

# AssumeRole: SourceIdentity is 2-256 and RoleSessionName 2-64 characters of [\w+=,.@-].
SOURCE_IDENTITY = re.compile(r"^[\w+=,.@-]{2,256}$")
SESSION_SECONDS = 900  # the AssumeRole minimum
RENEW_BEFORE = timedelta(minutes=2)
MAX_SESSIONS = 256


def traceable(analyst: str) -> bool:
    """True if STS accepts the id as a source identity unchanged."""
    return bool(SOURCE_IDENTITY.match(analyst)) and not analyst.lower().startswith("aws:")


@dataclass(frozen=True)
class _Held:
    session: boto3.Session
    expires: datetime


class AnalystSessions:
    """One role session per analyst, renewed shortly before expiry."""

    def __init__(self, role_arn: str, client: STSClient | None = None) -> None:
        self._role_arn = role_arn
        self._client: STSClient = client or boto3.client("sts")
        self._held: OrderedDict[str, _Held] = OrderedDict()

    def session(self, analyst: str, now: datetime | None = None) -> boto3.Session:
        if not traceable(analyst):
            raise ValueError("analyst id is not a valid source identity")
        now = now or datetime.now(UTC)
        held = self._held.get(analyst)
        if held is not None and held.expires - RENEW_BEFORE > now:
            self._held.move_to_end(analyst)
            return held.session
        try:
            creds = self._client.assume_role(
                RoleArn=self._role_arn,
                RoleSessionName=f"analyst-{analyst}"[:64],
                SourceIdentity=analyst,
                DurationSeconds=SESSION_SECONDS,
            )["Credentials"]
        except ClientError as exc:
            raise_if_transient(exc)
            raise
        session = boto3.Session(
            aws_access_key_id=creds["AccessKeyId"],
            aws_secret_access_key=creds["SecretAccessKey"],
            aws_session_token=creds["SessionToken"],
        )
        self._held[analyst] = _Held(session, creds["Expiration"])
        self._held.move_to_end(analyst)
        while len(self._held) > MAX_SESSIONS:
            self._held.popitem(last=False)
        return session
