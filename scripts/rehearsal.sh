#!/usr/bin/env bash
# Dress rehearsal for the live deployment: every service in one container, a Postgres that allows only 100
# connections, a small Redis pool, and only the public port. It runs the judges' steps, a load spike, and the
# "why did checkout errors spike?" drill, and fails if anything is off.
#
#   scripts/rehearsal.sh                 use ./bin/blinkut (built if missing)
#   IMAGE=blinkut scripts/rehearsal.sh   use a Docker image, like the hosting platform does
#   INCIDENTS="payment inventory"        also run the AI ops drills (about 2 minutes each)
set -euo pipefail
cd "$(dirname "$0")/.."
export DATABASE_URL="${DATABASE_URL:-postgres://postgres:postgres@localhost:5432/blinkut?sslmode=disable}"
export REDIS_URL="${REDIS_URL:-redis://localhost:6379/0}"
export SERVICE=all PORT="${PORT:-10000}" EVAL_ENABLED=true DEMO_TOKEN=rehearsal REDIS_POOL=200 PAYMENT_DECLINE_RATE=0.02
export FLASH_ADMIT_PER_SEC="${FLASH_ADMIT_PER_SEC:-100}"
export BASE_URL="http://localhost:$PORT"
log="$(mktemp)"
[ -x bin/blinkut ] || go build -o bin/blinkut ./cmd/blinkut

if [ -n "${IMAGE:-}" ]; then
  cid=$(docker run -d --network host -e DATABASE_URL -e REDIS_URL -e SERVICE -e PORT -e EVAL_ENABLED -e DEMO_TOKEN -e REDIS_POOL -e PAYMENT_DECLINE_RATE -e FLASH_ADMIT_PER_SEC "$IMAGE")
  trap 'docker rm -f "$cid" >/dev/null' EXIT
  logs() { docker logs "$cid" >"$log" 2>&1; }
else
  ./bin/blinkut >"$log" 2>&1 & pid=$!
  trap 'kill "$pid" 2>/dev/null || true' EXIT
  logs() { :; }
fi
for _ in $(seq 60); do curl -sf "$BASE_URL/health" >/dev/null && break; sleep 0.5; done

echo "== the judges' steps"
./bin/blinkut verify "$BASE_URL"

if command -v k6 >/dev/null; then
  echo "== spike"
  k6 run -q --no-usage-report --no-thresholds -e PEAK_RPS="${PEAK_RPS:-600}" -e BROWSE_RPS=100 -e DURATION="${DURATION:-20s}" \
    -e STOCK=50000 -e USERS=1000 loadtest/flash-sale.js 2>&1 | grep -v 'level=' | tee /tmp/rehearsal-k6.txt
  grep -Eq '^oversell_count +0$' /tmp/rehearsal-k6.txt || { echo "FAIL: oversell"; exit 1; }
fi
for kind in ${INCIDENTS:-}; do
  echo "== AI ops drill: $kind"
  INCIDENT_WARMUP_SEC=30 ./bin/blinkut incident "$kind"
done

logs
for bad in 'too many clients' 'DATA RACE' 'panic:' '"event":"circuit_open"'; do
  n=$(grep -c "$bad" "$log" || true)
  # The inventory drill is meant to open breakers; everything else never should.
  if [ "$bad" = '"event":"circuit_open"' ] && [ -n "${INCIDENTS:-}" ]; then continue; fi
  [ "$n" -eq 0 ] || { echo "FAIL: '$bad' appears $n times in the service log"; grep -m3 "$bad" "$log"; exit 1; }
done
echo "REHEARSAL PASSED"
