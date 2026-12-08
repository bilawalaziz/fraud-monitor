"""Turn AWS throttling and server errors into TransientError so the workflow retries them."""

from botocore.exceptions import ClientError

from fraud_review.domain.errors import TransientError

RETRYABLE_CODES = frozenset(
    {
        "ThrottlingException",
        "Throttling",
        "ProvisionedThroughputExceededException",
        "RequestLimitExceeded",
        "InternalServerError",
        "ServiceUnavailable",
    }
)


def error_code(exc: ClientError) -> str:
    return str(exc.response.get("Error", {}).get("Code", ""))


def raise_if_transient(exc: ClientError) -> None:
    if error_code(exc) in RETRYABLE_CODES:
        raise TransientError(f"{error_code(exc)}: {exc}") from exc
