#!/usr/bin/env bash
# Runs on the server: a minute of normal traffic, then a 45-second payment outage while buyers keep ordering, then
# the question to the AI ops copilot. It fails if the copilot names the wrong cause.
set -euo pipefail
cd "$(dirname "$0")/../.."
. ./.env
docker compose run --rm --no-deps -T -e BASE_URL=http://gateway:8080 -e DEMO_TOKEN="$DEMO_TOKEN" -e INCIDENT_WARMUP_SEC=60 \
  gateway incident payment
