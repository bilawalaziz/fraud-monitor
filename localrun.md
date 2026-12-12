# Run locally

The serverless review stack and the whole feedback loop on your machine, from the repo root.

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

Each script writes `serverless/results/<script>-local-<date>.json`. `feedback_local.py` runs the app with
Testcontainers Kafka and Postgres, the Lambdas under `sam local start-lambda`, the state machine
on Step Functions Local, and DynamoDB, SQS, SES and Cognito on the emulator.
