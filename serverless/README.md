# Serverless fraud review

One review case per transaction: an authenticated API call starts a Step Functions workflow
that scores the transaction with the shared rules, stores the case in DynamoDB and mails a
reviewer on REVIEW or ESCALATE. Everything is in [template.yaml](template.yaml).

```mermaid
flowchart LR
  C[Client] -->|POST /transactions + Cognito token| A[HTTP API<br/>JWT authorizer]
  A --> SUB[api_submit]
  SUB -->|StartExecution, name = transaction id| SF
  subgraph SF[Step Functions STANDARD]
    SC[Score] --> PE[Persist] --> CH{triage}
    CH -->|CLEAR| OK1((done))
    CH -->|REVIEW / ESCALATE| NO[Notify] --> OK2((done))
  end
  SC & PE & NO -. retries exhausted / permanent error .-> DLQ[(SQS DLQ)]
  PE <--> DB[(DynamoDB)]
  SC --> DB
  NO --> SES[SES]
  C -->|GET /cases/id, GET /cases?triage=| CA[api_cases] --> DB
```

## Design

Ports and adapters (`src/fraud_review/`):

| Layer | Files | Depends on |
|---|---|---|
| Domain | `domain/models.py`, `context.py`, `service.py`, `errors.py` | `app.rules` (rules and triage), `app.contracts`, `app.workflow.state` (shared with the streaming path) |
| Ports | `ports.py`: `CaseRepository`, `ContextProvider`, `Notifier`, `Clock` | domain models |
| Adapters | `adapters/dynamodb.py`, `ses.py`, `clock.py`; `memory.py` for tests | ports, boto3 |
| Inbound | `handlers/`: one thin Lambda handler per route or step; `wiring.py` builds the adapters | domain, adapters |

- **Triage**: any failed critical rule → ESCALATE; any other failed rule → REVIEW; else CLEAR.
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
| Cases by triage, newest first | GSI1: `GSI1PK = STATUS#<triage>`, `GSI1SK = <created_at ISO UTC>` |
| Model metadata for the rules | `PK = MODEL#<id>`, `SK = META` |
| Customer profile for the rules | `PK = CUSTOMER#<id>`, `SK = PROFILE` |

Missing context items, or missing fields, fall back to the same defaults as the streaming path.

## Tests

```bash
uv run pytest serverless/tests -v
```

No Docker or AWS account needed. They cover:
- The triage table and the use cases, run against in-memory fakes.
- The same repository contract run against both the fake and DynamoDB (moto), with the table
  built from `template.yaml`.
- The SES adapter (moto).
- The API handlers: 202, 200 duplicate and 400s.
- The three step handlers chained through JSON the way the state machine passes data.
- Static checks that the template, state machine and handlers agree: routes behind the JWT
  authorizer, Retry and Catch on every step, every triage routed, IAM scoped to the right
  resources.

CI also runs `sam validate --lint` and builds the Lambda bundle and imports every handler from it.

## Deploy locally on the AWS Emulator

```bash
bash serverless/scripts/emulator.sh up            # AWS's aws-emulator in Docker, port 9297
bash serverless/scripts/deploy_local.sh           # build bundle + sam deploy, stack fraud-review-local
eval "$(bash serverless/scripts/emulator.sh env)"
uv run python serverless/scripts/smoke.py --target local    # the deployed stack, through the API
uv run python serverless/scripts/invoke_local.py            # the Lambda code, in AWS's Lambda runtime
uv run python serverless/scripts/sfn_local.py               # the state machine, with the real code
bash serverless/scripts/emulator.sh down          # remove the container and its state
```

Each script writes `results/<script>-local-<date>.json`.

**`smoke.py`: the deployed stack, through the API.**
- **What passes:**
  - The stack deploys, and IAM is enforced between services.
  - The API returns 401 without a token or with a bad one, and passes a valid Cognito token through to the function.
  - A failed step is caught and sent to the DLQ with its error.
- **What it skips:** the emulator runs its own Python Lambdas on RustPython, which cannot load compiled extensions, so `pydantic_core` fails to import there. The script marks those checks SKIP and gives the reason.

**`invoke_local.py`: the Lambda code, in AWS's Lambda runtime.**
- **How it runs:** each handler runs with `sam local invoke` in `public.ecr.aws/lambda/python:3.13`, against the emulator's DynamoDB, SES and Step Functions. The script chains the steps itself.
- **What it checks:** the triage results, store-once, the notify rules, fault injection, the API's 202/200/400 responses, and reading and listing cases.

**`sfn_local.py`: the state machine, with the real code.**
- **How it runs:** Step Functions Local (`amazon/aws-stepfunctions-local`) runs the definition from `template.yaml`. It calls the handlers through `sam local start-lambda`, and DynamoDB, SES and SQS stay on the emulator.
- **What it checks:**
  - The three triage paths.
  - Step Functions retries a transient failure twice, then succeeds.
  - A permanent failure is caught and sent to the DLQ.
  - Submit returns 202, then 200 `DUPLICATE` for a repeat.
  - One mail per REVIEW or ESCALATE case.
- **Relay:** a small relay adds `X-Amz-Function-Error` to error responses. Lambda sends that header, `sam local start-lambda` does not, and without it Step Functions would treat failures as success.

**Networking:** the emulator joins the Docker network `fraud-review-net`. Its certificate names only `localhost` and `127.0.0.1`, so the containers map `localhost` to the emulator (`--add-host`).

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
