# fraud-monitor

Monitors a fraud model's predictions, applies business rules to each one, sends a sample to
human analysts, and measures the rules against their verdicts. The same rules
(`app/rules/engine.py`, triage in `app/rules/triage.py`) run on both paths:

- **Streaming (`app/`):** a FastAPI service consumes `fraud.predictions` from Kafka and runs a
  LangGraph workflow. It parses each message, fetches model and customer context from Postgres,
  applies the rules, requests a review, aggregates a time window and publishes a digest to
  `fraud.digest`. Failed messages go through retry topics to a DLQ. It deploys with Docker
  Compose (`docker/`) or Helm (`helm/`, `k8s/`).
- **Serverless review (`serverless/`):** a Step Functions workflow per review stores the case in
  DynamoDB, waits for an analyst's verdict, escalates on timeout, and sends the verdict back as a
  label. It is ports and adapters, defined in a SAM template; see
  [serverless/README.md](serverless/README.md).

```mermaid
flowchart LR
  subgraph Streaming
    K[(fraud.predictions)] --> G[LangGraph workflow] --> D[(fraud.digest)]
    G <--> P[(Postgres)]
    LC[label consumer] --> P
  end
  G -->|admitted predictions| RR[(fraud.review-requests)]
  subgraph Serverless
    RR --> B[bridge Lambda] --> S[Step Functions:<br/>wait for verdict]
    A[HTTP API + Cognito JWT] --> S
    S <--> T[(DynamoDB)]
    S --> E[SES: escalations]
  end
  AN[Analyst] -->|verdict| A
  S -->|label| L[(SQS labels)] --> LC
  R[app/rules: shared rules] --- G
  R --- S
```

## The feedback loop, app side

1. **`request_review`** (`app/workflow/review.py`) admits a prediction to review:
   - every ESCALATE
   - REVIEW at `review_sample_rate_review` (default 1.0)
   - a random CLEAR sample at `review_sample_rate_clear` (default 0.005)
   - REVIEW and CLEAR capped at `review_max_per_minute` per model

   Sampling is deterministic per review id, so a retried prediction samples the same way. The
   request carries a minimal context snapshot and is published to `fraud.review-requests`.
   A prediction whose `transaction_id` or `model_id` is not 1–128 printable ASCII characters
   can't be stored by the review workflow: it is logged, counted in
   `review_requests_rejected_total` and not published; the prediction itself goes on.
2. **The label consumer** (`app/labels/`) long-polls the SQS queue set in `LABELS_QUEUE_URL`
   (off when empty) and stores each label version once in `review_label_versions` and the latest
   in `review_labels`. It commits before deleting the message; invalid or conflicting labels are
   left to redrive to the labels DLQ.
3. **The digest** adds the label metrics for the model over the last `LABEL_METRICS_DAYS` (30).
   Labels arrive hours or days after a prediction, so a window-sized period would contain none.
   Each label is weighted by `1 / sample_probability`.

   | Field | Meaning |
   |---|---|
   | `labelled_count` | Flagged and sampled labels in the period. Labels of cases sent to the review API directly (`submitted`) are stored but not counted. |
   | `precision` | The weighted share of FRAUD among flagged (REVIEW and ESCALATE) labels. |
   | `false_discovery_rate` | `1 − precision`: flagged cases the analysts called LEGIT. |
   | `missed_fraud_rate` | The weighted share of FRAUD among the sampled CLEAR labels. |

   A rate is `null` when there are no labels to compute it from. If reading the labels fails, the
   digest is still sent without these fields.

## Analytics API

`/analytics/*` gives analysts a view of the labels and the routes to change rules. It is on only
when `ANALYTICS_JWT_ISSUER` is set.

- **Access:** a Cognito access token of the review stack's user pool, as `Authorization: Bearer`.
  It must be signed by one of the pool's keys (fetched from its JWKS and cached), from
  `ANALYTICS_JWT_ISSUER`, unexpired, with `token_use` `access`, a `client_id` listed in
  `ANALYTICS_JWT_CLIENT_IDS`, and `cognito:groups` holding `fraud-analysts`. Otherwise 401, or
  403 for a valid token of someone outside the group. Cognito access tokens have no `aud`, so the
  client is checked through `client_id`.
- **Filters** on every label route: `since` and `until` (ISO 8601 with a time zone; default the last
  `LABEL_METRICS_DAYS`, at most 366 days), `model_id`, `rule`, `verdict`, `customer_id` and
  `analyst`.

| Route | Returns |
|---|---|
| `/analytics/stats?by=model\|rule\|analyst\|triage\|day` | Per group: labelled, fraud and legit counts, and the weighted `precision` and `missed_fraud_rate`, computed as in the digest. A label counts in each rule it failed. |
| `/analytics/labels?limit=` | Labels, newest first; at most 200. |
| `/analytics/related/{review_id}?limit=` | The label, other labels of the same customer, and other customers' labels with the same set of failed rules. |

Labels stored before `customer_id` was sent have none, so they show up only under the same rules.

### Rule changes

Each change is recorded under the token's `username`. A ruleset runs nowhere until it is activated.

| Route | Does |
|---|---|
| `POST /analytics/rules/rulesets` | Publishes a draft (`base`, `rules`, `remove`, `note`) as a new ruleset. The server builds it again, so the new rule versions and the ruleset belong to the caller. 201, 422 if it can't run, 409 if the number was taken meanwhile. |
| `POST /analytics/rules/rulesets/{n}/backtests` | Replays the last `days` (1–90, default 30) of labels and records the run. |
| `POST /analytics/rules/rulesets/{n}/shadow` | Runs it in shadow next to the live rules, in the worker and in the Score Lambda. Needs a backtest first (409). |
| `POST /analytics/rules/rulesets/{n}/activate` | Puts it live. Needs the scope `fraud-review/rules.approve` (403 otherwise), a shadow run, and an approver who wrote none of it (409). A ruleset that was live before goes back at once, as a rollback. |

When `RULES_APPCONFIG_*` are all set, activation also deploys the ruleset to the Score Lambda's
AppConfig after Postgres commits. If that fails, the answer is 502: the ruleset is live in Postgres,
and `serverless/scripts/publish_ruleset.py --active` retries the deployment. With
`RULES_APPCONFIG_SHADOW_PROFILE` set too, a shadow run deploys to the Lambda's shadow profile and
activation clears it; the Lambda's decisions reach `shadow_results` through `SHADOW_RESULTS_QUEUE_URL`.

**Approval page:** `GET /analytics/rules/approve?ruleset=N`. Cognito puts custom scopes only in
tokens from its hosted sign-in, so password sign-ins (scripts, an analyst app) can publish,
backtest and shadow, but never activate. The page signs the analyst in through the hosted UI
(code flow with PKCE) as `RulesApprovalClient`, the only client allowed the scope. It shows the
changes against the live ruleset, the shadow run and the latest backtest, then activates with the
analyst's note. It cannot be framed and runs only its own script.

To turn it on, deploy the review stack with `RulesApprovalUrl` set to the page's https address,
then set `RULES_LOGIN_URL` (output `LoginUrl`) and `RULES_APPROVE_CLIENT_ID` (output
`RulesApprovalClientId`). The app accepts that client's tokens without listing it in
`ANALYTICS_JWT_CLIENT_IDS`. While either value is empty, the page answers 404 and no ruleset can
go live.

In Kubernetes, the app reads SQS with an IAM role through IRSA (`serviceAccount.annotations` in
the Helm values). The template's `LabelsConsumerPolicy` holds the permissions.

## Alerts

With `monitoring.serviceMonitor` and `monitoring.alerts` set in the Helm values, the chart adds a
ServiceMonitor and these Prometheus alerts (Prometheus Operator). Where they go is up to your
Alertmanager.

| Alert | What to do |
|---|---|
| `FraudMonitorRulesReloadFailing` | The worker keeps its last good ruleset. Its `ruleset_reload_failed` or `shadow_ruleset_failed` logs give the reason: Postgres unreachable, no active ruleset, or a rule that fails its tests. |
| `FraudMonitorRulesetDrift` | AppConfig serves the Score Lambda another ruleset than the worker's (`rules_appconfig_ruleset`, `rules_live_ruleset`), usually after an activation answered 502. Run `serverless/scripts/publish_ruleset.py --active`. If the worker is the one behind, see the row above. |
| `FraudMonitorRulesetDriftCheckFailing` | The pod can't read AppConfig. Check its `appconfig_ruleset_check_failed` logs and that its role has the review stack's `RulesDeployPolicyArn`. |

The drift check runs only when all `RULES_APPCONFIG_*` settings are set.

## Development

```bash
uv sync --dev
uv run ruff check .
uv run mypy app/ serverless/src
uv run pytest tests/ -m "not integration"     # streaming path
uv run pytest tests/ -m integration           # Postgres and Kafka via Testcontainers (Docker)
uv run pytest serverless/tests                 # serverless path (no Docker or AWS needed)
```

The whole loop runs locally with `serverless/scripts/feedback_local.py`, described in
[localrun.md](localrun.md).
