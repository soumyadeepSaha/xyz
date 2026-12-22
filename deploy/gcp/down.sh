#!/usr/bin/env bash
# Removes everything up.sh created: the server with its data, its address and the firewall rule. gcloud asks before
# it deletes the server.
set -euo pipefail
. "$(cd "$(dirname "$0")" && pwd)/settings.sh"
if exists compute instances describe "$NAME" --zone "$ZONE"; then
  gcloud compute instances delete "$NAME" --zone "$ZONE"
fi
if exists compute addresses describe "$NAME" --region "$REGION"; then
  gcloud compute addresses delete "$NAME" --region "$REGION" --quiet
fi
if exists compute firewall-rules describe "$NAME-web"; then
  gcloud compute firewall-rules delete "$NAME-web" --quiet
fi
echo "Nothing is left running."
