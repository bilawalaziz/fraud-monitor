"""POST /transactions: validate and start one review execution per transaction.

The execution is named after the transaction id, so a repeated submission cannot start a second
workflow: Step Functions refuses the name and the API answers 200 with the existing case id.
"""

import json
from typing import Any

from botocore.exceptions import ClientError
from pydantic import ValidationError

from fraud_review.adapters.aws_errors import error_code
from fraud_review.domain.models import Transaction
from fraud_review.handlers import wiring
from fraud_review.handlers.http import caller, json_body, response
from fraud_review.handlers.logs import get_logger

log = get_logger(__name__)


def execution_arn(state_machine_arn: str, name: str) -> str:
    return state_machine_arn.replace(":stateMachine:", ":execution:", 1) + f":{name}"


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    try:
        payload = json_body(event)
    except (ValueError, UnicodeDecodeError):
        return response(400, {"error": "body must be a JSON object"})
    try:
        tx = Transaction.model_validate(payload)
    except ValidationError as exc:
        details = exc.errors(include_url=False, include_context=False, include_input=False)
        return response(400, {"error": "invalid transaction", "details": details})

    sm_arn = wiring.state_machine_arn()
    try:
        started = wiring.stepfunctions().start_execution(
            stateMachineArn=sm_arn,
            name=tx.transaction_id,
            input=json.dumps({"transaction": tx.model_dump(mode="json")}),
        )
    except ClientError as exc:
        if error_code(exc) != "ExecutionAlreadyExists":
            raise
        log.info("duplicate_submission", transaction_id=tx.transaction_id, caller=caller(event))
        return response(
            200,
            {
                "case_id": tx.transaction_id,
                "status": "DUPLICATE",
                "execution_arn": execution_arn(sm_arn, tx.transaction_id),
            },
        )
    log.info("submitted", transaction_id=tx.transaction_id, caller=caller(event))
    return response(
        202,
        {
            "case_id": tx.transaction_id,
            "status": "ACCEPTED",
            "execution_arn": started["executionArn"],
        },
    )
