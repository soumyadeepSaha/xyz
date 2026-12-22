#!/usr/bin/env bash
# Puts the site on a Google Cloud server in Mumbai, with HTTPS, and checks it. In Cloud Shell
# (https://shell.cloud.google.com), with a project that has billing or the free trial switched on:
#
#   git clone https://github.com/soumyadeepSaha/xyz && bash xyz/deploy/gcp/up.sh
#
# Run it again to update the site to the newest commit. The server costs money while it exists; remove everything
# with: bash xyz/deploy/gcp/down.sh
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
. "$here/settings.sh"

if exists compute instances describe "$NAME" --zone "$ZONE"; then
  echo "== updating the existing server"
  gcloud compute instances add-metadata "$NAME" --zone "$ZONE" --metadata-from-file=startup-script="$here/server.sh"
  gcloud compute ssh "$NAME" --zone "$ZONE" --quiet --command 'sudo google_metadata_script_runner startup' | sed 's/.*startup-script: //'
  ip="$(gcloud compute addresses describe "$NAME" --region "$REGION" --format='value(address)')"
else
  echo "== creating the server $NAME ($MACHINE in $ZONE, project $PROJECT)"
  gcloud services enable compute.googleapis.com
  # A fixed address, so the link you hand in keeps working if the server restarts.
  exists compute addresses describe "$NAME" --region "$REGION" || gcloud compute addresses create "$NAME" --region "$REGION"
  exists compute firewall-rules describe "$NAME-web" ||
    gcloud compute firewall-rules create "$NAME-web" --allow=tcp:80,tcp:443,udp:443 --target-tags="$NAME" --source-ranges=0.0.0.0/0
  ip="$(gcloud compute addresses describe "$NAME" --region "$REGION" --format='value(address)')"
  gcloud compute instances create "$NAME" --zone "$ZONE" --machine-type "$MACHINE" --address "$ip" --tags "$NAME" \
    --image-family=debian-12 --image-project=debian-cloud --boot-disk-size=50GB --boot-disk-type=pd-ssd \
    --metadata="demo-token=$(openssl rand -hex 12)" --metadata-from-file=startup-script="$here/server.sh"
  echo "== installing and testing the site on the server: about 5 minutes"
  follow "$NAME" 'DHAMAKA READY' 'DHAMAKA FAILED' 20 || {
    echo "That did not work. The server's own log: gcloud compute ssh $NAME --zone $ZONE --command 'sudo journalctl -u google-startup-scripts'"
    exit 1
  }
fi

site="https://${ip//./-}.sslip.io"
curl -fsS -m 10 "$site/health" >/dev/null || {
  echo "HTTPS is not ready yet; it usually is a few minutes later. Until then use plain http."
  site="http://$ip"
}
key="$(gcloud compute instances describe "$NAME" --zone "$ZONE" --format=json |
  python3 -c 'import json, sys; print(next(i["value"] for i in json.load(sys.stdin)["metadata"]["items"] if i["key"] == "demo-token"))')"
cat <<END

Your site:            $site
For your live demo:   $site/#key=$key
                      (this link can break payments for 45 seconds, so share it only with the judges)

Next:
  the 3,000 requests/s load test   bash $here/loadtest.sh
  an outage for the AI to explain  bash $here/outage.sh
  remove everything                bash $here/down.sh
END
