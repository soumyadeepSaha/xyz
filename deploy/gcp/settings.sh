# shellcheck shell=bash
# Shared by up.sh, loadtest.sh, outage.sh and down.sh. Override any of these before running them, for example:
#   ZONE=asia-south2-a MACHINE=e2-standard-8 bash deploy/gcp/up.sh
NAME="${NAME:-dhamaka}"
ZONE="${ZONE:-asia-south1-a}" # Mumbai
REGION="${ZONE%-*}"
MACHINE="${MACHINE:-e2-standard-4}" # 4 CPUs, 16 GB

PROJECT="$(gcloud config get-value project 2>/dev/null || true)"
if [ -z "$PROJECT" ] || [ "$PROJECT" = "(unset)" ]; then
  echo "No project is chosen yet. Pick one of these, then run this script again:"
  gcloud projects list --format='value(projectId)' | sed 's/^/  gcloud config set project /'
  exit 1
fi

exists() { gcloud "$@" >/dev/null 2>&1; }

# follow prints what a machine writes to its console until a line matches one of the two patterns.
follow() { # machine, good pattern, bad pattern, minutes
  local from=0 out next until=$((SECONDS + $4 * 60))
  while [ "$SECONDS" -lt "$until" ]; do
    out="$(gcloud compute instances get-serial-port-output "$1" --zone "$ZONE" --start "$from" 2>&1 || true)"
    next="$(grep -oE 'start=[0-9]+' <<<"$out" | tail -1 | cut -d= -f2 || true)"
    [ -z "$next" ] || from="$next"
    # Google puts "... startup-script: " in front of every line of our script.
    grep -oE 'startup-script: .*' <<<"$out" | cut -d' ' -f2- | tr -d '\r' || true
    if grep -qE "$2" <<<"$out"; then return 0; fi
    if grep -qE "$3" <<<"$out"; then return 1; fi
    sleep 5
  done
  echo "Still not done after $4 minutes."
  return 1
}
