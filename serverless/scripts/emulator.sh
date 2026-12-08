#!/usr/bin/env bash
# Run AWS's aws-emulator for the local fraud-review stack.
#
#   serverless/scripts/emulator.sh up       # build the image if missing, start, wait until healthy
#   serverless/scripts/emulator.sh env      # print the exports that point AWS SDKs and the CLI at it
#   serverless/scripts/emulator.sh status
#   serverless/scripts/emulator.sh down     # remove the container and serverless/.local/emu-home
#
# The emulator certificate only names 127.0.0.1, so clients use https://127.0.0.1:9297 with its CA.
# Credentials are dummies (--auth off), but IAM is still enforced between services: a state
# machine's role must trust states.amazonaws.com and allow the calls it makes.
set -euo pipefail

cd "$(dirname "$0")/../.."

# Git Bash on Windows rewrites POSIX paths passed to docker; disable that and mount with the Windows path.
export MSYS_NO_PATHCONV=1
if pwd -W >/dev/null 2>&1; then REPO="$(pwd -W)"; else REPO="$(pwd)"; fi

IMAGE=sensor-spike/aws-emulator:1.0.556
NAME=fraud-review-emulator
PORT=9297
STATE=serverless/.local
EMU_HOME=$STATE/emu-home
CA_FILE=$EMU_HOME/$PORT/ca.pem

log() { printf '==> %s\n' "$*"; }
die() { printf 'error: %s\n' "$*" >&2; exit 1; }

healthy() { [ "$(curl -sk --max-time 3 "https://127.0.0.1:$PORT/__admin/health" || true)" = ok ] && [ -f "$CA_FILE" ]; }

up() {
  docker image inspect "$IMAGE" >/dev/null 2>&1 || { log "building $IMAGE"; docker build -t "$IMAGE" serverless/emulator; }
  mkdir -p "$EMU_HOME"
  if [ "$(docker inspect -f '{{.State.Running}}' "$NAME" 2>/dev/null || true)" != true ]; then
    docker rm -f "$NAME" >/dev/null 2>&1 || true
    log "starting $NAME on 127.0.0.1:$PORT"
    docker run -d --name "$NAME" --label fraud-review-local=1 --memory=2g --memory-swap=2g \
      -p "127.0.0.1:$PORT:$PORT" -v "$REPO/$EMU_HOME:/home/emulator/.aws/emulator" \
      "$IMAGE" -p "$PORT" --telemetry off --auth off >/dev/null
  fi
  for _ in $(seq 1 60); do healthy && { log "healthy"; return; }; sleep 1; done
  docker logs --tail 40 "$NAME" >&2 || true
  die "the emulator did not become healthy"
}

env_exports() {
  cat <<EOF
export AWS_ENDPOINT_URL=https://127.0.0.1:$PORT
export AWS_CA_BUNDLE=$REPO/$CA_FILE
export AWS_ACCESS_KEY_ID=local
export AWS_SECRET_ACCESS_KEY=local
export AWS_DEFAULT_REGION=eu-central-1
export AWS_EC2_METADATA_DISABLED=true
export AWS_DISABLE_HOST_PREFIX_INJECTION=true
EOF
}

status() {
  docker ps -a --filter "name=^/$NAME$" --format '{{.Names}}  {{.Status}}'
  healthy && echo "health: ok" || echo "health: down"
}

down() {
  docker rm -f "$NAME" >/dev/null 2>&1 || true
  rm -rf "$EMU_HOME"
  log "removed $NAME and $EMU_HOME"
}

case "${1:-}" in
  up) up ;;
  env) env_exports ;;
  status) status ;;
  down) down ;;
  *) die "usage: $0 up|env|status|down" ;;
esac
