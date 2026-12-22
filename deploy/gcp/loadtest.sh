#!/usr/bin/env bash
# Load-tests the live site from a second machine in the same city, so the generator does not steal CPU from the
# site. The machine deletes itself at the end. It runs the brief's spike (3,000 reserves a second on one product,
# plus browsing) and then the "almost everybody pays" profile, and saves both reports.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
. "$here/settings.sh"

ip="$(gcloud compute addresses describe "$NAME" --region "$REGION" --format='value(address)')"
site="${BASE_URL:-https://${ip//./-}.sslip.io}"
script="$(mktemp)"
cat >"$script" <<END
#!/usr/bin/env bash
set -euo pipefail
trap 'echo "LOADTEST FAILED"' ERR
cd /root
curl -fsSL https://github.com/grafana/k6/releases/download/v0.54.0/k6-v0.54.0-linux-amd64.tar.gz | tar xz --strip-components=1
echo '$(base64 -w0 <"$here/../../loadtest/flash-sale.js")' | base64 -d >flash-sale.js
ulimit -n 100000
echo "== $site from \$(hostname), \$(nproc) CPUs, \$(date -u '+%F %T UTC')"
./k6 run -q --no-usage-report -e BASE_URL=$site -e PROFILE=full flash-sale.js 2>/dev/null
sleep 20
./k6 run -q --no-usage-report -e BASE_URL=$site -e PROFILE=orders -e SETTLE_SEC=20 flash-sale.js 2>/dev/null
echo "LOADTEST DONE"
END

echo "== starting the load generator (about 5 minutes in total)"
gcloud compute instances create "$NAME-k6" --zone "$ZONE" --machine-type "${K6_MACHINE:-e2-standard-4}" \
  --image-family=debian-12 --image-project=debian-cloud --metadata-from-file=startup-script="$script" \
  --max-run-duration=30m --instance-termination-action=DELETE
trap 'gcloud compute instances delete "$NAME-k6" --zone "$ZONE" --quiet' EXIT
report="$here/../../loadtest/results/live-$(date +%Y%m%d-%H%M).txt"
follow "$NAME-k6" 'LOADTEST DONE' 'LOADTEST FAILED' 15 | tee "$report"
echo "Saved as $(cd "$(dirname "$report")" && pwd)/$(basename "$report")"
