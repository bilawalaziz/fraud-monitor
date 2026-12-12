# Serverless fraud review

The human half of the fraud-ops feedback loop:

1. The streaming app flags a prediction and publishes a review request to Kafka.
2. A Step Functions workflow scores it, stores a case and waits for an analyst's verdict.
3. The verdict goes back to the app as a label on SQS.
4. The app stores the label and reports the rules' precision in its digest.

Transactions can also enter through an authenticated API. Everything AWS-side is in
[template.yaml](template.yaml), with the state machine in
[statemachine/review.asl.yaml](statemachine/review.asl.yaml); the app side is in `app/` (see the
[root README](../README.md)).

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
  AN[Analyst in fraud-analysts] -->|confirm page:<br/>POST /cases/id/verdict| API --> VD[api_verdict]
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

- **Persist** sets NEW when a verdict is needed (REVIEW, ESCALATE or a sampled CLEAR), otherwise
  CLEARED.
- **Timeouts:** `VerdictTimeoutSeconds` and `EscalationTimeoutSeconds`, 24 h each by default.
- **Mail** goes out for ESCALATE cases and every escalation. Other cases wait in
  `GET /cases?status=AWAITING_VERDICT`, earliest due first.

## Contracts

All three carry `schema_version: 1`. The models are in `app/contracts/review.py`.

**Review request** (Kafka `fraud.review-requests`, key = `review_id`):

| Field | Meaning |
|---|---|
| `review_id` | `r-` + 40 hex digits of sha256(`model_id\|transaction_id`): the run name and the case id. The API path hashes `api\|model_id\|transaction_id`. |
| `prediction` | The prediction as consumed; ids are 1–128 printable ASCII characters. |
| `triage`, `failed_rules`, `rules_version` | The app's decision and the rules behind it. |
| `context` | Snapshot of the rule inputs: model threshold and version, customer `is_vip`, `as_of`. |
| `selection`, `sample_probability` | `flagged` (ESCALATE, sampled REVIEW), `sampled` (CLEAR) or `submitted` (API). |
| `requested_at` | When the app published it. |

The case stores the payload hash: sha256 of the canonical JSON without `requested_at` and
`context.as_of`.

**Claim** (`POST /cases/{case_id}/claim`, release with `DELETE`): any `fraud-analysts` token.
Holds an open case for 15 minutes; claiming again renews it. 409 names who holds it and until when.

**Verdict** (`POST /cases/{case_id}/verdict`): a JWT access token with the scope
`fraud-review/verdicts.write`, an `Idempotency-Key` header, and
`{"verdict": "FRAUD" | "LEGIT", "note": "..."}` (note at most 1000 characters). The caller must
hold the case's claim.

**Correction** (`POST /cases/{case_id}/correction`): the same scope and key, on a decided case,
with a required note. It replaces the verdict and sends it as the next label version.

**Confirm page** (`GET /confirm?case=<id>&verdict=FRAUD|LEGIT`, no auth): signs the analyst in
through Cognito's hosted page (code flow with PKCE, `ConfirmClient`), claims and shows the case
and records the verdict, or a correction on a decided case. It is the only way to get the verdict scope: Cognito never puts custom scopes in
password sign-in tokens. The page can't be framed and runs only its own script.

| Status | When |
|---|---|
| 202 | Accepted. A retry with the same key gets 202 again. |
| 200 | Already recorded for this analyst and key. |
| 400 | Missing key or bad body. |
| 403 | Not in `fraud-analysts`. |
| 404 | No such case. |
| 409 | The case isn't open, the caller doesn't hold its claim, or the wait has closed. |
| 503 | Throttled or a service error; retry with the same key. |

**Label** (SQS `LabelsQueue`): `review_id`, `transaction_id`, `model_id`, `triage`, `selection`,
`sample_probability`, `failed_rules`, `rules_version`, `verdict`, `analyst` (the token's `sub`),
`labelled_at`, `label_version` (1, then one more per correction), and optional `customer_id`,
`amount`, `currency`.

## Design

Ports and adapters in `src/fraud_review/`: `domain/`, `ports.py`, `adapters/` (`memory.py` for
tests) and one thin handler per route, step or trigger in `handlers/`.

- **Idempotency:** the run name is the review id. The bridge compares payload hashes (same:
  duplicate; different: conflict, to `ReviewDlq`). Persist writes conditionally. The label
  consumer inserts with `ON CONFLICT DO NOTHING`.
- **Verdicts:** only `fraud-analysts` members, also for `GET /cases`. The authorizer accepts the
  stack's app client, `ConfirmClient` and those in `TrustedClientIds`; a verdict also needs the
  confirm page's scope, checked by the route and by `api_verdict`. Only the analyst holding the
  claim can submit; within it, a conditional hold allows one submission at a time, a hold older
  than 5 minutes can be taken over, and after delivery a retry is answered 202 from the hold.
  `RecordVerdict` is the only writer of the verdict; a correction is a new label version.
- **Task tokens:** in their own table with a TTL. Written by `request_verdict`, read and deleted
  by `api_verdict`, never logged, mailed or stored on the case.
- **Audit:** every case transition is conditional on a version and writes an
  `EVENT#<version>#<event>` item in the same transaction.
- **Traceability:** `api_verdict` makes its AWS calls in a `VerdictCallerRole` session with
  `SourceIdentity` = the analyst's `sub`, so CloudTrail names the analyst. `AuditTrailMode`:
  `case-data` (default, adds DynamoDB data events), `management` or `none`.
- **Failures:** Lambda steps retry transient errors (2 s, ×2, 3 attempts). Anything else goes to
  `ReviewDlq` as `{source: "run", run, input}` and the run ends in `ReviewFailed`.
- **Replay:** a run started with `replay: true` takes the case over while its owner is still the
  failed run, and resumes from the case's status: it reopens an open stage, records a delivered
  verdict or resends a label. Otherwise it ends in `Superseded`.

**Least privilege:**

| Function | May call |
|---|---|
| Submit | `StartExecution` on the state machine, `DescribeExecution` on its executions |
| Bridge | The same, plus `sqs:SendMessage` on `ReviewDlq` and the failure queue, and the Kafka secret |
| Score | `GetItem` on the cases table; read the live and shadow ruleset profiles in AppConfig; `SendMessage` on `ShadowResultsQueue` |
| Persist, RecordVerdict | `GetItem`, `PutItem` on the cases table |
| RequestVerdict | `GetItem`, `PutItem` on cases; `PutItem` on tokens; `SendEmail` from one identity |
| Verdict | `sts:AssumeRole` and `sts:SetSourceIdentity` on `VerdictCallerRole` only |
| `VerdictCallerRole` (analyst sessions) | `GetItem`, `UpdateItem` on cases, and `PutItem` for corrections; `GetItem`, `DeleteItem` on tokens; `SendTaskSuccess` on `*` (the action has no resource type), granted to this role only; `SendMessage` on `LabelsQueue` for corrections |
| Cases | `GetItem`, `Query` on the table and GSI1 |
| Confirm | Nothing: it serves the page |
| State machine | Invoke its four step functions; send to `ReviewDlq` and `LabelsQueue`; `UpdateItem` on cases |
| App (`LabelsConsumerPolicy`) | `ReceiveMessage`, `DeleteMessage`, `GetQueueAttributes` on `LabelsQueue` and `ShadowResultsQueue` |

### DynamoDB access patterns

| Access | Key |
|---|---|
| Case by id | `PK = CASE#<review_id>`, `SK = CASE` |
| Audit events of a case | `PK = CASE#<review_id>`, `SK` begins with `EVENT#` |
| Cases by status (analyst queue) | GSI1: `GSI1PK = STATUS#<status>`, `GSI1SK` = due time (open) or closing time |
| Rule context (API path) | `MODEL#<id>/META`, `CUSTOMER#<id>/PROFILE` |
| Task token | Tokens table: `case_id`, `stage` |

## Capacity and cost

- **Review rate:** `r = ESCALATE rate + min(REVIEW rate × review_sample_rate_review + CLEAR rate ×
  review_sample_rate_clear, review_max_per_minute)`, the cap per model and app process.
- **Open executions** ≈ `r × mean wait`; the default quota is 1,000,000 per account and Region.
- **Analysts** must decide `r` cases per second on average, or cases end UNRESOLVED.
- **Cost** ≈ reviews × states per review (Cleared 4, Decided 8–9, Unresolved 8) × the Standard
  transition price, plus Lambda, DynamoDB, SQS, SES and, with `case-data`, about 12 CloudTrail
  data events per decided review.

## Retention

| Store | Retention |
|---|---|
| `LabelsQueue`, `ShadowResultsQueue` | 4 days |
| `LabelsDlq`, `ReviewDlq`, `BridgeFailureQueue` | 14 days |
| Task tokens | TTL at due time + 1 day |
| Step Functions history | 90 days after the run closes; the run name is reusable after that |
| Cases table and audit events | `CaseRetentionDays` after creation (default 30), by DynamoDB TTL; point-in-time recovery keeps deleted items up to 35 days |
| Lambda logs | `LogRetentionDays` (default 14) |
| Postgres `review_labels`, `review_label_versions` | Kept (training data) |
| CloudTrail log files | `AuditLogRetentionDays` (default 400) |

## Runbook

Every alarm notifies the stack's SNS topic (output `AlarmTopicArn`) when it fires and when it
recovers. `AlarmEmail` subscribes one address, which must confirm AWS's email first; subscribe a
pager or chat integration to the topic directly.

| Alarm | What to do |
|---|---|
| `ReviewDlqAlarm` | Read the message. `source: bridge` with `conflict`: fix the producer, don't replay. A failed run: fix the cause, then `scripts/replay.py list` and `scripts/replay.py run --message-id ID` (or `--case REVIEW_ID`). |
| `BridgeFailureAlarm` | Re-read the listed Kafka offsets and send them to the bridge again. |
| `LabelsDlqAlarm` | Check the app logs (`label_invalid`, `label_conflict`, `label_store_failed`), fix, then redrive the DLQ. |
| `LabelsBacklogAlarm` | Check the consumer, `LABELS_QUEUE_URL` and the pod's IAM role. |
| `ExecutionsFailedAlarm` | See `ReviewDlqAlarm`. |
| `ExecutionsTimedOutAlarm` | Unexpected (no execution timeout is set); read the run's history. |
| `RulesReloadAlarm` | The Score Lambda kept its last good ruleset. Its `ruleset_reload_failed` log gives the reason: wrong AppConfig IDs, a missing seed deployment, or a ruleset that fails its tests (only if deployed without `publish_ruleset.py`, which tests it first). Deploy the active ruleset again with `scripts/publish_ruleset.py --active`. |

## Tests

```bash
uv run pytest serverless/tests -v
```

No Docker or AWS account needed: the use cases on in-memory fakes and on moto (DynamoDB, STS,
SQS), the bridge, the verdict API, the step handlers chained as the state machine passes data,
and static checks that the template, state machine and handlers agree. CI also runs
`sam validate --lint` and builds the Lambda bundle.

## Deploy to AWS

Prerequisites: Kafka brokers reachable from the Lambda trigger, the SCRAM secret in Secrets
Manager, and a verified `NotifyEmail` in SES.

```bash
uv run python serverless/scripts/build_bundle.py
sam deploy --guided -t serverless/template.yaml
#   NotifyEmail, KafkaBootstrapServers, KafkaTopic, KafkaSecretArn; leave JwtIssuerBase empty
#   TrustedClientIds: other app clients of the pool whose analyst tokens the API accepts
#   AuditTrailMode: none if an organization trail already logs this account
uv run python serverless/scripts/smoke.py --target aws --stack <stack> --notify-email <address>
sam delete --stack-name <stack>
```

Analysts record verdicts at the `ConfirmUrl` output. An analyst app links there; with a
password sign-in it can read cases but not record verdicts.

Then connect the app:
- Attach the `LabelsConsumerPolicyArn` output to the app's IAM role (IRSA through
  `serviceAccount.annotations`).
- Set `LABELS_QUEUE_URL`, `SHADOW_RESULTS_QUEUE_URL` and `AWS_REGION`.
- For the analytics API, set `ANALYTICS_JWT_ISSUER` to
  `https://cognito-idp.<region>.amazonaws.com/<UserPoolId>` and `ANALYTICS_JWT_CLIENT_IDS` to
  `UserPoolClientId` plus any in `TrustedClientIds`.
