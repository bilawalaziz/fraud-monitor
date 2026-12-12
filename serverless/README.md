# Serverless fraud review

The human half of the fraud-ops feedback loop:

1. The streaming app flags a prediction and publishes a review request to Kafka.
2. A Step Functions workflow scores it, stores a case and waits for an analyst's verdict.
3. The verdict goes back to the app as a label on SQS.
4. The app stores the label and reports the rules' precision in its digest.

Transactions can also enter through an authenticated API. Everything AWS-side is in
[template.yaml](template.yaml); the app side is in `app/` (see the [root README](../README.md)).

```mermaid
flowchart LR
  subgraph App[Streaming app]
    P[(fraud.predictions)] --> G[rules + triage] --> RQ[request_review<br/>admission control]
    LC[label consumer] --> PG[(Postgres<br/>review_labels)] --> DG[digest:<br/>precision, missed fraud]
  end
  RQ --> K[(Kafka<br/>fraud.review-requests)]
  K -->|Lambda Kafka trigger| BR[bridge]
  BR -->|StartExecution, name = review_id| SF[Step Functions STANDARD]
  BR -. invalid / conflict .-> DLQ[(ReviewDlq)]
  C[Client] -->|POST /transactions| API[HTTP API<br/>Cognito JWT] --> SUB[api_submit] --> SF
  SF -->|waitForTaskToken| RV[request_verdict] --> TOK[(ReviewTokens)]
  RV -->|ESCALATE, escalations| SES[SES mail]
  AN[Analyst in fraud-analysts] -->|POST /cases/id/verdict| API --> VD[api_verdict]
  VD -->|AssumeRole, SourceIdentity = analyst| ROLE[VerdictCallerRole session]
  ROLE -->|SendTaskSuccess| SF
  ROLE -. case and token items .-> DB
  CT[CloudTrail trail] -. API calls, case items .-> AUD[(audit bucket)]
  SF --> REC[record_verdict] --> DB[(Cases table)]
  SF -->|sqs:sendMessage| LQ[(LabelsQueue)] --> LC
  LQ -. 5 receives .-> LDLQ[(LabelsDlq)]
```

### The state machine

```mermaid
flowchart TD
  S[Score] --> P[Persist] --> R{RouteByStatus}
  R -->|CLEARED| CL((Cleared))
  R -->|AWAITING_VERDICT, ESCALATED,<br/>DECIDED, UNRESOLVED| AR((AlreadyReviewed))
  R -->|other| UK((UnknownStatus: Fail))
  R -->|NEW| T[SetTimeouts] --> RV[RequestVerdict<br/>wait, analyst stage]
  RV -->|verdict| RC[RecordVerdict] --> SL[SendLabel] --> D((Decided))
  RV -->|States.Timeout| E[Escalate<br/>wait, escalation stage]
  E -->|verdict| RC
  E -->|States.Timeout| MU[MarkUnresolved<br/>dynamodb:updateItem] --> U((Unresolved))
  S & P & RV & E & RC & SL & MU -. retries exhausted .-> Q[SendToDlq] --> F((ReviewFailed))
```

- **Persist** sets the status to NEW when a verdict is needed (REVIEW, ESCALATE or a sampled
  CLEAR), otherwise CLEARED.
- **Timeouts** come from the parameters `VerdictTimeoutSeconds` and `EscalationTimeoutSeconds`
  (24 h each by default). `SetTimeouts` converts them to numbers with `States.StringToJson`, and
  the wait tasks read them through `TimeoutSecondsPath`. Only `States.Timeout` is caught; no
  heartbeat is used.
- **Mail** goes out only for ESCALATE cases and for every escalation. REVIEW and sampled CLEAR
  cases wait in the analyst queue, `GET /cases?status=AWAITING_VERDICT`, earliest due first.

## Contracts

All three carry `schema_version: 1`. The models are in `app/contracts/review.py`, shared by the
app and the Lambdas.

**Review request** (Kafka `fraud.review-requests`, key = `review_id`):

| Field | Meaning |
|---|---|
| `review_id` | `r-` + the first 40 hex digits of sha256(`model_id|transaction_id`). It is the run name and the case id, and it never changes. The API path uses sha256(`api|model_id|transaction_id`), so the two paths never share a run or a case. |
| `prediction` | The prediction as the app consumed it. `transaction_id` and `model_id` must be 1–128 printable ASCII characters, the limit of the case store and the label table. The app counts a prediction outside it (`review_requests_rejected_total`) instead of publishing it; the bridge parks one as `invalid`. |
| `triage`, `failed_rules`, `rules_version` | The app's decision and the rules that produced it. |
| `context` | A minimal snapshot of the rule inputs: model threshold and version, customer `is_vip`, `as_of`. No coordinates, no card data. |
| `selection`, `sample_probability` | `flagged`: every ESCALATE (probability 1), and REVIEW at `review_sample_rate_review`. `sampled`: CLEAR at `review_sample_rate_clear`. Cases sent to the API are `submitted`; their labels are stored but left out of the digest rates, since the app did not choose them. |
| `requested_at` | When the app published it. |

The **payload hash** is the sha256 of the request's canonical JSON, without `requested_at` and
`context.as_of`. It is stored on the case. On the Kafka path, a request without a snapshot is
rejected, never filled from live data. The API path looks the context up and records
`context_source: "lookup"`.

**Verdict** (`POST /cases/{case_id}/verdict`): needs a JWT access token and an `Idempotency-Key`
header. The body is `{"verdict": "FRAUD" | "LEGIT", "note": "..."}`, with the note at most 1000
characters.

| Status | When |
|---|---|
| 202 | Accepted: the waiting run received the verdict. A retry with the same key after that is answered 202 again, never sent twice. |
| 200 | The same analyst and key were already recorded. |
| 400 | Missing or bad `Idempotency-Key`, or a bad body. |
| 403 | The caller is not in the `fraud-analysts` group, or its `sub` can't be a source identity (see Traceability). |
| 404 | No such case. |
| 409 | The case isn't open, another submission holds it, or the wait has closed (timed out or answered). |
| 503 | Throttled or a service error. Retry with the same key. |

**Label** (SQS `LabelsQueue`): `review_id`, `transaction_id`, `model_id`, `triage`, `selection`,
`sample_probability`, `failed_rules` (names), `rules_version`, `verdict`, `analyst` (the
token's `sub`), `labelled_at`, and `customer_id`, `amount`, `currency` (optional, added within
schema version 1, so older consumers ignore them).

## Design

Ports and adapters (`src/fraud_review/`):

| Layer | Files | Depends on |
|---|---|---|
| Domain | `domain/models.py`, `context.py`, `service.py`, `errors.py` | `app.rules`, `app.contracts`, `app.workflow.state` |
| Ports | `ports.py`: `CaseRepository`, `TokenStore`, `TaskCallback`, `ContextProvider`, `Notifier`, `Clock`, `WorkflowStarter`, `Quarantine` | domain models |
| Adapters | `adapters/dynamodb.py`, `stepfunctions.py`, `sqs.py`, `ses.py`, `clock.py`, `identity.py` (analyst role sessions); `memory.py` for tests | ports, boto3 |
| Inbound | `handlers/`: one thin handler per route, step or trigger; `wiring.py` builds the adapters | domain, adapters |

**Idempotency, end to end:**
- **Bridge:**
  - StartExecution with the same name and input as a *running* execution returns that run. This
    is documented, and measured on the emulator.
  - On `ExecutionAlreadyExists` (a closed run, or a different input), the bridge compares the
    payload hash from `DescribeExecution`. The same hash is a duplicate; a different hash is a
    conflict and goes to `ReviewDlq`.
- **Persist** writes with a condition. After the 90-day name window, a repeat finds the case. The
  same hash ends at `AlreadyReviewed`. A different hash raises `ConflictError`, a
  `PermanentError`, which is caught and sent to the DLQ.
- **The label consumer** inserts with `ON CONFLICT DO NOTHING` and commits before it deletes the
  message. An identical duplicate is dropped; a conflicting one is left to redrive to `LabelsDlq`.

**Verdicts:**
- **Authorisation:** the analyst must be in the `fraud-analysts` group, to submit a verdict and
  to read cases (`GET /cases`), which hold customer and model data.
  - The authorizer accepts access tokens of the stack's own app client, plus those listed in
    `TrustedClientIds` (other analyst clients of the same user pool; empty by default).
  - The groups are read from the bearer token the JWT authorizer has verified, and only if the
    token's `sub` equals the verified `sub`.
  - AWS doesn't document how the authorizer passes array claims to the function. The emulator
    flattens them to a string, so the flattened claim is never parsed.
- **Race between analysts:**
  - Step Functions accepts one `SendTaskSuccess` per task; later calls get `TaskTimedOut`.
  - Before sending, `api_verdict` places a conditional hold on the case, so a second analyst gets
    a clear 409 rather than a late failure.
  - A hold older than 5 minutes can be taken over, and escalation clears it.
  - `TaskTimedOut`, `TaskDoesNotExist` and `InvalidToken` release the hold and return 409.
  - **After a delivery** the hold gets `delivered_at` and is never taken over as stale. A retry
    by the same analyst and key (for example after a lost 202) is answered 202 from the hold,
    without calling Step Functions again. If marking or deleting the token fails after the
    delivery, the answer is still 202, and a missing token under the same hold means the same.
- **One writer:** `RecordVerdict` writes the verdict with a version check, in one
  `TransactWriteItems` with its audit event.
- **Task tokens:**
  - They live in their own table (`case_id`, `stage`), with TTL at the due time plus a day.
  - Only `request_verdict` writes it; only `api_verdict` reads and deletes it.
  - Tokens are never logged, mailed, stored on the case or passed through the run state.

**Case lifecycle and audit:**
- Statuses: NEW, CLEARED, AWAITING_VERDICT, ESCALATED, DECIDED, UNRESOLVED.
- Every transition is conditional on a version counter.
- Audit events `EVENT#<version>#<event>` (created, analyst_requested, escalation_requested,
  verdict_recorded) are written in the same transaction as the change.
- UNRESOLVED is a single `updateItem` that sets `unresolved_at` on the case. Its condition also
  accepts the case it already wrote (UNRESOLVED with `unresolved_at` = the state's
  `EnteredTime`, which stays the same across retries), so a retry after a write that committed
  but answered late does not fail the run.

**Traceability (CloudTrail):**
- **The trail** (`AuditTrail`, parameter `AuditTrailMode`):
  - `management` logs API calls, among them `StartExecution`, `SendTaskSuccess` and `AssumeRole`
    (all management events in the Step Functions and STS docs). One copy of management events
    is delivered free; S3 storage is charged.
  - `case-data` (the default) adds DynamoDB data events on the cases and tokens tables:
    `GetItem`, `PutItem`, `UpdateItem`, `DeleteItem`, `TransactWriteItems`, `Query`. These are
    charged per event. The records hold the item key, not the other attributes.
  - `none` creates nothing, for accounts whose organization trail already records these.
  - Log-file validation is on. The bucket is private, encrypted (SSE-S3), versioned, kept on
    stack deletion and expires files after `AuditLogRetentionDays`. Its policy is exactly the
    one the CloudTrail guide gives, scoped with `aws:SourceArn` to this trail.
- **Who decided:** `api_verdict` makes every AWS call of a verdict (case hold, token read and
  delete, `SendTaskSuccess`) in a session of `VerdictCallerRole`, assumed with
  `SourceIdentity` = the analyst's `sub`.
  - CloudTrail records the source identity on the `AssumeRole` event and, as
    `userIdentity.sessionContext.sourceIdentity`, on every call made in that session. It can't
    be changed during the session.
  - The role trusts only the verdict function's role, and only with a source identity
    (`sts:SourceIdentity` must match `?*`). The function's own role has no data access.
  - Sessions last 900 s (the minimum) and are reused per analyst until 2 minutes before they
    expire.
  - A `sub` outside `[\w+=,.@-]{2,256}`, or starting with `aws:`, is refused with 403 rather
    than rewritten. Cognito subs are UUIDs.
- **Read the trail:** for a case, search the trail's files (or Athena over the bucket) for
  `SendTaskSuccess` and the cases-table events whose key is `CASE#<review_id>`. The
  `sessionContext.sourceIdentity` names the analyst. The case's own audit items and the
  label's `analyst` field record the same person from the application's side.

**Failures:**
- **Retries:**
  - Lambda steps retry `TransientError` and the Lambda service errors by exact name (2 s, ×2,
    3 attempts).
  - `SendLabel` retries `States.TaskFailed`, which is safe because resending a label is harmless.
  - `MarkUnresolved` retries the DynamoDB throttling errors.
- **Catch:** anything else is sent to `ReviewDlq` as `{source: "run", run, input}`, where `run` is
  the execution name and `input` is the state with `$.error`. The run ends in `ReviewFailed`.
  Every Choice has a Default.
- **Replay:** a run started with `replay: true` stores its case as usual, then `AdoptReplay` makes
  it the case's owner (`run_name`, with a `replay_started` audit event) and resumes where the case
  stands:
  - An open stage is stepped back so the normal verdict request reopens it with a new task token.
    AWAITING_VERDICT is reopened at the analyst stage, ESCALATED at the escalation stage.
  - A verdict that was delivered but not recorded is recorded.
  - DECIDED resends its label.
  - CLEARED and UNRESOLVED end.
  - A replay takes the case only while its owner is still the run that failed (`replay_of`).
    Otherwise it ends in `Superseded` without a write, so a replay of a copy of the same DLQ
    message can't take the case from one already running. The owner check is part of the
    conditional write, so of two racing replays one wins.
  - Replays are new runs, not redrives: redrive restarts at the unsuccessful step, which for a
    caught run is `ReviewFailed` again.
  - `RouteByStatus` checks `IsPresent` before `BooleanEquals`, because `BooleanEquals` on a
    missing `$.replay` fails the run with `States.Runtime` (measured on Step Functions Local).
- **Bridge:** it raises if a quarantine send fails, so the Kafka trigger retries the batch. That
  is safe because starts are idempotent.
  - `ReportBatchItemFailures` is not used: the Lambda guide lists it for Kafka but the
    CloudFormation reference doesn't, and an ignored partial reply would commit failed offsets.

**Least privilege:**

| Function | May call |
|---|---|
| Submit | `StartExecution` on the state machine, `DescribeExecution` on its executions |
| Bridge | The same, plus `sqs:SendMessage` on `ReviewDlq` and the failure queue, and the Kafka secret |
| Score | `GetItem` on the cases table |
| Persist, RecordVerdict | `GetItem`, `PutItem` on the cases table |
| RequestVerdict | `GetItem`, `PutItem` on cases; `PutItem` on tokens; `SendEmail` from one identity |
| Verdict | `sts:AssumeRole` and `sts:SetSourceIdentity` on `VerdictCallerRole` only |
| `VerdictCallerRole` (analyst sessions) | `GetItem`, `UpdateItem` on cases; `GetItem`, `DeleteItem` on tokens; `SendTaskSuccess` on `*` (the action has no resource type), granted to this role only |
| Cases | `GetItem`, `Query` on the table and GSI1 |
| State machine | Invoke its four step functions; send to `ReviewDlq` and `LabelsQueue`; `UpdateItem` on cases |
| App (`LabelsConsumerPolicy`) | `ReceiveMessage`, `DeleteMessage`, `GetQueueAttributes` on `LabelsQueue` |

### DynamoDB access patterns

| Access | Key |
|---|---|
| Case by id | `PK = CASE#<review_id>`, `SK = CASE` |
| Audit events of a case | `PK = CASE#<review_id>`, `SK` begins with `EVENT#` |
| Cases by status (analyst queue) | GSI1: `GSI1PK = STATUS#<status>`; `GSI1SK` is the due time for open cases, otherwise the decision or unresolved time |
| Rule context (API path) | `MODEL#<id>/META`, `CUSTOMER#<id>/PROFILE` |
| Task token | Tokens table: `case_id`, `stage` |

## Capacity and cost

Figures depend on measured traffic, so these are formulas, not numbers.

- **Review rate:** `r = ESCALATE rate + min(REVIEW rate × review_sample_rate_review + CLEAR rate
  × review_sample_rate_clear, cap)`.
  - The cap is `review_max_per_minute` per model and per app process.
  - ESCALATE is never sampled or capped.
- **Open executions:** about `r × W`, where `W` is the mean wait for a verdict (at most
  `VerdictTimeoutSeconds + EscalationTimeoutSeconds`).
  - The default quota is 1,000,000 open executions per account and Region. It is adjustable;
    above it, StartExecution fails with `ExecutionLimitExceeded`.
  - With the default cap (60/min = 1/s) and a 48 h worst case, REVIEW and sampled CLEAR from one
    model on one process stay under 172,800. ESCALATE adds its own rate × `W` on top.
- **Analysts:** they must decide at least `r` cases per second on average, or the queue grows
  and cases end UNRESOLVED. That is the binding limit, and the reason admission control sits in
  the app.
- **Mail:** one per ESCALATE case and one per escalation. The SES sandbox allows 200 messages per
  24 hours and 1 per second, to verified addresses only.
- **Cost per month** ≈ reviews × state transitions per review × the regional Standard transition
  price. Add Lambda (invocations × duration × memory), DynamoDB writes, SQS requests and SES
  messages. Use the pricing pages for the Region; prices are not copied here.
  - **States entered per path** (measured): Cleared 4, Decided 8 (9 with an escalation),
    Unresolved 8. Retries add more.
- **CloudTrail:** management events, one copy free. With `case-data`, add the data-event price
  × DynamoDB calls on the two tables: about 12 per decided review (Persist 1, RequestVerdict 3,
  the verdict call 6, RecordVerdict 2) plus each `GET /cases` read. Plus S3 storage of the log files.
- **STS:** one `AssumeRole` per analyst every ~13 minutes of activity.

## Retention

| Store | Retention |
|---|---|
| `LabelsQueue` | 4 days |
| `LabelsDlq`, `ReviewDlq`, `BridgeFailureQueue` | 14 days |
| Task tokens | TTL at due time + 1 day. DynamoDB deletes expired items within a few days and they stay readable until then; a late token only gets `TaskTimedOut`. |
| Step Functions history | 90 days after the run closes (the AWS default). The run name can be reused only after that. |
| Cases table and audit events | Kept; a retention period is still to be decided. |
| Postgres `review_labels` | Kept; this is the training data. |
| Lambda logs | Not set in the template, so they never expire; to be decided. |
| CloudTrail log files | `AuditLogRetentionDays` (default 400); old versions 30 days after replacement. The bucket is retained when the stack is deleted. |

## Runbook

The alarms have **no actions** yet; wire them to an SNS topic or pager when deploying.

| Alarm | Meaning | What to do |
|---|---|---|
| `ReviewDlqAlarm` | A run failed after its retries, or the bridge parked a record (`source: bridge`, with `reason` `invalid` or `conflict`) | Read the message. For a run, `run` names the failed execution, `input.error` holds the cause and `input` holds the request. Messages parked before this format are the bare state input. For `conflict`, the same review id arrived with different content: find the producer bug, don't replay. A retried Kafka batch parks its records again, so the same record can appear more than once: handle each `dedup_key` (`topic/partition/offset`) once. For a run, fix the cause, then `scripts/replay.py list` (a dry run: every message is put back) and `scripts/replay.py run --message-id ID` (or `--case REVIEW_ID`). The replay run is named `<review_id>-r-<8 hex of the message id>`, so running it twice reports DUPLICATE. The message is deleted only after the run exists. It refuses bridge records and a case with several failed runs (pick one by message id). A message whose case a later run already owns is stale: it is reported as SUPERSEDED and deleted without a run, because that later run reports its own failures. The operator needs `sqs:ReceiveMessage`, `ChangeMessageVisibility` and `DeleteMessage` on the DLQ, `states:StartExecution` and `DescribeExecution`, and `dynamodb:GetItem` on the cases table. |
| `BridgeFailureAlarm` | The Kafka trigger gave up on a batch (5 retries or 1 h record age) | The message holds only metadata: topic, partition and offsets, no payloads. Re-read those offsets from Kafka while the topic still has them, fix the cause, and send them to the bridge again; starts are idempotent. |
| `LabelsDlqAlarm` | A label was received 5 times without being stored: invalid, conflicting, or Postgres failed | Check the app logs (`label_invalid`, `label_conflict`, `label_store_failed`). After the fix, move the messages back with SQS DLQ redrive (`StartMessageMoveTask` or the console). Redriven messages get new message IDs, and the insert is idempotent. |
| `LabelsBacklogAlarm` | The oldest label has waited over 1 h | The consumer isn't running or can't read. Check `LABELS_QUEUE_URL`, the pod's IAM role (IRSA) and the app logs. |
| `ExecutionsFailedAlarm` | A run ended in failure | See `ReviewDlqAlarm`. |
| `ExecutionsTimedOutAlarm` | A run hit an execution timeout | No execution-level timeout is set, so this is unexpected (for example the 1-year maximum). Read the run's history. |

## Tests

```bash
uv run pytest serverless/tests -v
```

No Docker or AWS account needed. They cover:
- The use cases against in-memory fakes. The same repository and token-store contracts also run
  against DynamoDB (moto), with tables built from `template.yaml`.
- The bridge with events in the documented Kafka shape: duplicates, conflicts, invalid records,
  and a failed quarantine send.
- The verdict API: the group check, holds, retries after a delivery, the idempotency key, and
  the 4xx/5xx paths. The case reads' group check.
- Analyst role sessions on moto STS: the source identity, reuse and renewal.
- The step handlers chained through JSON the way the state machine passes data.
- Static checks that the template, state machine and handlers agree:
  - routes behind the authorizer
  - Retry and Catch, every status routed, the timeouts
  - the Kafka trigger settings, IAM and the alarms
  - the trail's selectors, its bucket policy and the analyst role's trust
  - `MarkUnresolved`'s update run twice on moto, as a retry would

CI also runs `sam validate --lint`, builds the Lambda bundle and imports every handler from it.

## Run locally

```bash
bash serverless/scripts/emulator.sh up            # AWS's aws-emulator in Docker, port 9297
bash serverless/scripts/deploy_local.sh           # build the bundle, sam deploy, stack fraud-review-local
eval "$(bash serverless/scripts/emulator.sh env)"
uv run python serverless/scripts/feedback_local.py          # the whole loop, end to end
uv run python serverless/scripts/replay_local.py            # failed runs replayed with the replay tool
uv run python serverless/scripts/invoke_local.py            # each handler in AWS's Lambda runtime
uv run python serverless/scripts/smoke.py --target local    # the deployed stack, through its API
bash serverless/scripts/emulator.sh down
```

Each script writes `results/<script>-local-<date>.json`.

**`feedback_local.py`: the whole loop** (24 checks).
- **What runs where:**
  - The app runs in-process, with Kafka and Postgres from Testcontainers.
  - The Lambdas run in `public.ecr.aws/lambda/python:3.13` under `sam local start-lambda`.
  - Step Functions Local runs the state machine from `template.yaml`, with short timeouts.
  - DynamoDB, SQS, SES and Cognito are on the emulator.
- **The Kafka trigger is not emulated:** the script reads `fraud.review-requests` and invokes
  the bridge with the documented event shape.
- **The execution role is stood in for:** `sam local` runs functions with the caller's
  credentials, while on AWS the Lambda service assumes the function's role. The script adds the
  emulator account to `VerdictFunctionRole`'s trust, assumes it, and gives those credentials to
  the verdict Lambda only. `VerdictCallerRole` stays as deployed.
- **So is the trail:** the emulator's CloudFormation reports `AuditTrail` as created but does
  not create it. The script creates it through the CloudTrail API with the template's name,
  bucket, log-file validation and selectors, and starts it. The bucket and its policy are the
  stack's own.
- **What it checks:**
  - Duplicate, conflict and invalid handling.
  - Verdicts made with real Cognito tokens: a non-member gets 403, and a second analyst gets 409.
  - A run that times out, escalates and ends UNRESOLVED.
  - The audit trail.
  - The labels in Postgres, and the digest's precision (2/3) and missed-fraud rate (0).
  - The trail's log files: both analysts assumed `VerdictCallerRole` as themselves, and every
    call in those sessions carries an analyst's source identity.

**`replay_local.py`: replay** (12 checks). The same engine and Lambdas, with a relay that fails
one invocation of a chosen function, either before it runs or after it ran (its writes stay).
Each failed run is replayed with the replay tool's code against the DLQ:
- **Died waiting for the analyst:** the case stays open with a dead token, and a verdict gets
  409. The replay reopens it with a new token and the verdict is recorded. A replay of a copy of
  the message, started straight after the first, leaves the case to it. A copy that arrives
  after the case closed is dropped without a run, so the label is sent once.
- **Verdict delivered, not recorded:** the replay records the delivered verdict.
- **Verdict recorded, label not sent:** the replay resends the label.

**`invoke_local.py`:** runs each handler in the Lambda runtime against the emulator. It checks:
- the triage results and store-once
- the verdict requests and mail rules
- fault injection
- the API responses

**`smoke.py`:** checks the deployed stack on the emulator.
- The emulator runs its own Lambdas on RustPython, which can't load `pydantic_core`, so the
  workflow checks are marked SKIP.
- For the authorizer, see the emulator gaps below.

**`sfn_local.py`** holds the Step Functions Local helpers. One is a relay that adds
`X-Amz-Function-Error` to failed invocations. Real Lambda sends that header and
`sam local start-lambda` doesn't; without it, failures would look like successes.

**Emulator and Step Functions Local gaps** (measured; the probes are in the git-ignored `.scratch/`):
- **`cognito:groups`:** the emulator passes it to the function as the string `"[\"g\"]"`. Hence
  the token-based check above.
- **The JWT authorizer's issuer:** on the emulator, `${UserPool}` (and `!Ref UserPool`) inside
  the authorizer resolve to the pool's name, while tokens carry the pool ID. So `smoke.py` gets
  401 for valid tokens. The template follows the documented semantics (Ref returns the pool ID)
  and is not changed for this.
- **A repeated StartExecution while the run is going:** Step Functions Local starts a second run
  under the same name, while AWS and the emulator return the first. `feedback_local.py` repeats
  only after the run has closed.
- **The trail checks its bucket policy:** CreateTrail accepts the documented statements and
  rejects them with an added `aws:SecureTransport` deny (`InsufficientS3BucketPolicyException`),
  so the template has no such deny.
- **`AWS::CloudTrail::Trail` through CloudFormation:** the emulator marks it CREATE_COMPLETE
  without creating a trail (`TrailNotFoundException`). The CloudTrail API works.
- **CloudTrail on the emulator** matches the documented fields: `requestParameters.sourceIdentity`
  on `AssumeRole`, `userIdentity.sessionContext.sourceIdentity` on later calls. It enforces the
  role trust (no `AssumeRole` without a source identity, or from another principal). It
  replaces `taskToken` and `output` of `SendTaskSuccess` with `HIDDEN_DUE_TO_SECURITY_REASONS`;
  the AWS docs don't say what AWS logs for these. In `feedback_local.py`, `SendTaskSuccess` goes
  to Step Functions Local, so the trail shows the analysts' DynamoDB calls, not that one.
- **Template workarounds, which also work on AWS:**
  - The HTTP API, authorizer, routes and state machine are plain CloudFormation resources,
    because the emulator's SAM transform drops the authorizer and `DefinitionSubstitutions`.
  - `JwtIssuerBase` is set only locally.
  - Score defaults `RetryCount` to 0, because the emulator's context object lacks it.

## Deploy to AWS

**Prerequisites:**
- **Kafka must be reachable from the trigger:** the trigger connects to *every advertised
  broker*, not just the bootstrap servers.
  - Brokers inside Kubernetes need routable advertised listeners, TLS with SASL/SCRAM, and a VPC
    and security-group path.
  - Cluster DNS names and ClusterIPs won't work.
- **The SCRAM secret** in Secrets Manager.
- **A verified `NotifyEmail` in SES:** the sandbox sends only to verified addresses.

```bash
uv run python serverless/scripts/build_bundle.py
sam deploy --guided -t serverless/template.yaml
#   NotifyEmail, KafkaBootstrapServers, KafkaTopic, KafkaSecretArn; leave JwtIssuerBase empty
#   TrustedClientIds: other app clients of the pool whose analyst tokens the API accepts
#   AuditTrailMode: none if an organization trail already logs this account
uv run python serverless/scripts/smoke.py --target aws --stack <stack> --notify-email <address>
sam delete --stack-name <stack>
```

Then connect the app:
- Attach the `LabelsConsumerPolicyArn` output to the app's IAM role, and annotate the Helm
  service account with that role (`serviceAccount.annotations`, IRSA).
- Set `LABELS_QUEUE_URL` and `AWS_REGION`.
- For the analytics API, set `ANALYTICS_JWT_ISSUER` to
  `https://cognito-idp.<region>.amazonaws.com/<UserPoolId>` and `ANALYTICS_JWT_CLIENT_IDS` to
  the app clients whose tokens it accepts (`UserPoolClientId`, and any in `TrustedClientIds`).

### Verified only on AWS

- **The Kafka trigger:** provisioned pollers, the consumer group, offsets, retries, the
  on-failure destination and the network path.
- **Concurrency and timing:** callback races under real concurrency, and the 24 h timeouts.
- **The JWT authorizer:** the real Cognito issuer, and how it passes `cognito:groups`.
- **IAM and alarms:** the `SendTaskSuccess` grant on `*`, and the alarms firing.
- **CloudTrail:** whether `SendTaskSuccess` records hide the task token and output, DynamoDB
  data-event delivery for the two tables, delivery delay, and whether a TLS-only deny on the
  audit bucket keeps delivery working (wanted as hardening; the emulator refuses it).
- **SES:** quotas outside the sandbox.
- **Label serialization:** whether Step Functions serializes the label body as it did locally.

### Production gaps (not built)

- **Disaster recovery:** regional recovery, RTO and RPO.
- **Tuning:** load testing, batch size and pollers, Lambda memory and concurrency.
- **Analyst workflow:** case assignment and claim leases, an analyst UI, and verdict corrections
  as new versions.
- **Data:**
  - GDPR deletion across Kafka, DynamoDB, Step Functions history, SQS and Postgres.
  - A schema registry.
- **CI:** integration gates against a real AWS environment.
- **Rules:** a versioned rules package. The Lambdas import `app/rules` directly today.
