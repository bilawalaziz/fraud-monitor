#!/usr/bin/env bash
# Build the bundle and deploy template.yaml to the local AWS Emulator.
set -euo pipefail
cd "$(dirname "$0")/../.."

eval "$(bash serverless/scripts/emulator.sh env)"
export SAM_CLI_TELEMETRY=0
SAM=${SAM:-sam}
command -v "$SAM" >/dev/null 2>&1 || SAM="/c/Program Files/Amazon/AWSSAMCLI/bin/sam.cmd"

STACK=${STACK:-fraud-review-local}
BUCKET=${BUCKET:-fraud-review-artifacts}
NOTIFY_EMAIL=${NOTIFY_EMAIL:-reviewer@example.com}

uv run python serverless/scripts/build_bundle.py
TEMPLATE=$(uv run python serverless/scripts/emulator_template.py)
aws s3api head-bucket --bucket "$BUCKET" >/dev/null 2>&1 || aws s3 mb "s3://$BUCKET" >/dev/null
"$SAM" deploy \
  --template-file "$TEMPLATE" \
  --stack-name "$STACK" \
  --s3-bucket "$BUCKET" \
  --capabilities CAPABILITY_IAM \
  --region "$AWS_DEFAULT_REGION" \
  --parameter-overrides "NotifyEmail=$NOTIFY_EMAIL" AllowFaultInjection=true "JwtIssuerBase=$AWS_ENDPOINT_URL" \
  --no-confirm-changeset --no-fail-on-empty-changeset
