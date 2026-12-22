#!/usr/bin/env bash
# Gives the AI ops copilot something real to explain: buyers keep ordering while the payment provider is down for
# 45 seconds. Orders wait, then go through late.
#
#   bash deploy/gcp/outage.sh              now; afterwards it asks the copilot why, and shows the answer
#   bash deploy/gcp/outage.sh 20:03        once, at the next 20:03 Indian time (the server waits; you can log out)
#   bash deploy/gcp/outage.sh 20:03 daily  every day at 20:03, until you run: bash deploy/gcp/outage.sh stop
#
# The brief asks "why did checkout errors spike at 20:03?", and the copilot looks back 24 hours. With the daily
# drill that question always has a true answer. Tell the judges that it is a drill.
set -euo pipefail
. "$(cd "$(dirname "$0")" && pwd)/settings.sh"
export TZ=Asia/Kolkata
drill=/opt/dhamaka/deploy/gcp/drill.sh
on_server() { gcloud compute ssh "$NAME" --zone "$ZONE" --quiet --command "$1"; }

case "${1:-now}" in
now) on_server "sudo $drill" ;;
stop) on_server "sudo systemctl stop dhamaka-outage.timer; echo 'No more drills.'" ;;
*)
  start="$(date -d "2000-01-01 $1:05 60 seconds ago" +%T)" # a minute of traffic first
  if [ "${2:-}" = daily ]; then
    day='*-*-*'
  elif [[ "$(date +%T)" < "$start" ]]; then
    day="$(date +%F)"
  else
    day="$(date -d tomorrow +%F)"
  fi
  on_server "sudo systemctl stop dhamaka-outage.timer 2>/dev/null
    sudo systemd-run --unit=dhamaka-outage --timer-property=AccuracySec=1s --on-calendar='$day $start $TZ' $drill &&
    systemctl list-timers dhamaka-outage.timer --no-pager"
  ;;
esac
