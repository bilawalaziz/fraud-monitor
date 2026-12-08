# fraud-monitor

Monitors a fraud model's predictions and applies business rules to each one. The same rules
(`app/rules/registry.py`) run on two paths:

- **Streaming (`app/`)**: a FastAPI service consumes `fraud.predictions` from Kafka and runs a
  LangGraph workflow: parse, fetch model and customer context from Postgres, apply the rules,
  aggregate a time window, publish a digest to `fraud.digest`. Failed messages go through retry
  topics to a DLQ. Deployed with Docker Compose (`docker/`) or Helm (`helm/`, `k8s/`).
- **Serverless review (`serverless/`)**: an HTTP API behind a Cognito JWT authorizer starts one
  Step Functions execution per transaction; Lambda steps score it, store one review case in
  DynamoDB and mail a reviewer through SES on REVIEW or ESCALATE. Ports and adapters, defined in a
  SAM template. See [serverless/README.md](serverless/README.md).

```mermaid
flowchart LR
  subgraph Streaming
    K[(Kafka fraud.predictions)] --> G[LangGraph workflow] --> D[(Kafka fraud.digest)]
    G <--> P[(Postgres)]
  end
  subgraph Serverless
    A[HTTP API + Cognito JWT] --> S[Step Functions] --> L[Lambda steps]
    L <--> T[(DynamoDB)]
    L --> E[SES]
    S -. failures .-> Q[(SQS DLQ)]
  end
  R[app/rules: shared rules] --- G
  R --- L
```

## Development

```bash
uv sync --dev
uv run ruff check .
uv run mypy app/ serverless/src
uv run pytest tests/ -m "not integration"     # streaming path
uv run pytest serverless/tests                 # serverless path (no Docker or AWS needed)
```
