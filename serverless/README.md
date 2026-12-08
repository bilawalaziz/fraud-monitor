# Serverless fraud review

One review case per transaction: an authenticated API call starts a Step Functions workflow
that scores the transaction with the shared rules, stores the case in DynamoDB and mails a
reviewer on REVIEW or BLOCK. Everything is in [template.yaml](template.yaml).

```mermaid
flowchart LR
  C[Client] -->|POST /transactions + Cognito token| A[HTTP API<br/>JWT authorizer]
  A --> SUB[api_submit]
  SUB -->|StartExecution, name = transaction id| SF
  subgraph SF[Step Functions STANDARD]
    SC[Score] --> PE[Persist] --> CH{decision}
    CH -->|APPROVE| OK1((done))
    CH -->|REVIEW / BLOCK| NO[Notify] --> OK2((done))
  end
  SC & PE & NO -. retries exhausted / permanent error .-> DLQ[(SQS DLQ)]
  PE <--> DB[(DynamoDB)]
  SC --> DB
  NO --> SES[SES]
  C -->|GET /cases/id, GET /cases?decision=| CA[api_cases] --> DB
```

## Design

Ports and adapters (`src/fraud_review/`):

| Layer | Files | Depends on |
|---|---|---|
| Domain | `domain/models.py`, `decision.py`, `context.py`, `service.py`, `errors.py` | `app.rules`, `app.workflow.state` (shared with the streaming path) |
| Ports | `ports.py`: `CaseRepository`, `ContextProvider`, `Notifier`, `Clock` | domain models |
| Adapters | `adapters/dynamodb.py`, `ses.py`, `clock.py`; `memory.py` for tests | ports, boto3 |
| Inbound | `handlers/`: one thin Lambda handler per route or step; `wiring.py` builds the adapters | domain, adapters |

- **Decision**: any failed critical rule → BLOCK; any other failed rule → REVIEW; else APPROVE.
- **Idempotency**: the execution is named after the transaction id, so a repeated POST returns
  200 `DUPLICATE` instead of starting a second workflow. Persist writes with
  `attribute_not_exists(PK)`, so a retried step returns the stored case and never writes a second one.
- **Failures**: each Lambda step retries `TransientError` and Lambda service errors (2 s, ×2,
  3 attempts). Anything else, or retries exhausted, is caught and sent to the DLQ with the input
  and the error, then the execution fails. Throttling from DynamoDB or SES becomes
  `TransientError`.
- **Least privilege**: each function may call only what it uses (Score: `GetItem`; Persist:
  `PutItem`, `GetItem`; Cases: `GetItem`, `Query` on the table and GSI1; Notify: `SendEmail` from
  one identity). The state machine role may invoke the three step functions and send to the DLQ.
- **Fault injection** (parameter `AllowFaultInjection`, default off): a transaction with
  `features.simulate_failure` = `transient` fails Score twice and then succeeds; `permanent`
  goes to the DLQ.

### DynamoDB access patterns (one table)

| Access | Key |
|---|---|
| Case by id | `PK = CASE#<id>`, `SK = CASE` |
| Cases by decision, newest first | GSI1: `GSI1PK = STATUS#<decision>`, `GSI1SK = <created_at ISO UTC>` |
| Model metadata for the rules | `PK = MODEL#<id>`, `SK = META` |
| Customer profile for the rules | `PK = CUSTOMER#<id>`, `SK = PROFILE` |

Missing context items, or missing fields, fall back to the same defaults as the streaming path.

## Tests

```bash
uv run pytest serverless/tests -v
```

No Docker or AWS account needed. They cover:
- The decision table and the use cases, run against in-memory fakes.
- The same repository contract run against both the fake and DynamoDB (moto), with the table
  built from `template.yaml`.
- The SES adapter (moto).
- The API handlers: 202, 200 duplicate and 400s.
- The three step handlers chained through JSON the way the state machine passes data.
- Static checks that the template, state machine and handlers agree: routes behind the JWT
  authorizer, Retry and Catch on every step, every decision routed, IAM scoped to the right
  resources.

CI also runs `sam validate --lint` and builds the Lambda bundle and imports every handler from it.

## Deploy locally on the AWS Emulator

```bash
bash serverless/scripts/emulator.sh up            # AWS's aws-emulator in Docker, port 9297
bash serverless/scripts/deploy_local.sh           # build bundle + sam deploy, stack fraud-review-local
eval "$(bash serverless/scripts/emulator.sh env)"
uv run python serverless/scripts/smoke.py --target local
bash serverless/scripts/emulator.sh down          # remove the container and its state
```

The smoke script writes `results/smoke-local-<date>.json`. What the emulator can and cannot show:

- **Works**: the whole stack deploys, and IAM is enforced between services. The API returns
  401 without a token or with a bad one, and passes a valid Cognito token through to the
  function. A failed step is caught and sent to the DLQ with its error.
- **Cannot run**: the Lambda code itself. The emulator runs Python Lambdas on RustPython, which
  cannot load compiled extensions, so `pydantic_core` fails to import. The script marks those
  workflow checks SKIP with the reason; the tests above cover them. A deploy to AWS runs them.

Local workarounds in the template, all of which work the same on AWS:
- The HTTP API, JWT authorizer, routes and the state machine are plain CloudFormation resources,
  not SAM shorthand: the emulator's SAM transform drops the authorizer and
  `DefinitionSubstitutions`.
- `JwtIssuerBase` is empty on AWS. Locally it is the emulator endpoint, which issues tokens as
  `<endpoint>/<pool>`.
- Score reads `RetryCount` from `$$.State` with a default of 0. The emulator's context object
  has no `RetryCount`.

## Deploy to AWS

```bash
uv run python serverless/scripts/build_bundle.py
sam deploy --guided -t serverless/template.yaml   # set NotifyEmail; leave JwtIssuerBase empty
uv run python serverless/scripts/smoke.py --target aws --stack <stack> --notify-email <address>
sam delete --stack-name <stack>
```

SES starts in the sandbox: confirm the verification mail for `NotifyEmail` before running the smoke test.
