#!/usr/bin/env bash
# Kills one of the two inventory copies (kill -9, like a crash) while a sale is running on the live setup. The sale
# must go on without overselling, and Docker must bring the copy back.
#   sudo scripts/crash.sh https://localhost
set -euo pipefail
cd "$(dirname "$0")/.."
site="${1:?usage: scripts/crash.sh https://site}"
report="$(mktemp)"
k6 run -q --no-usage-report -e BASE_URL="$site" -e PEAK_RPS=300 -e DURATION=30 -e STOCK=3000 loadtest/flash-sale.js >"$report" 2>&1 &
sale=$!
sleep 20
victim="$(docker compose ps -q inventory | head -1)"
kill -9 "$(docker inspect -f '{{.State.Pid}}' "$victim")"
echo "killed one inventory copy ($(docker inspect -f '{{.Name}}' "$victim")) 20 s into the sale"
wait "$sale" && ok=yes || ok=no
sed -n '/==== Dhamaka/,$p' "$report"
[ "$ok" = yes ] || { echo "FAIL: the sale did not survive the crash"; tail -20 "$report"; exit 1; }
alive="$(docker compose ps inventory --status running -q | wc -l)"
echo "inventory copies running again: $alive, restarts of the killed one: $(docker inspect -f '{{.RestartCount}}' "$victim")"
[ "$alive" -eq 2 ] || { echo "FAIL: the crashed copy did not come back"; exit 1; }
echo "CRASH TEST PASSED"
