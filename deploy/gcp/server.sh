#!/usr/bin/env bash
# Turns a plain Debian or Ubuntu machine into the live site: installs Docker, fetches the repo, creates secrets
# and starts everything with HTTPS. Run it again to update the site to the newest commit.
#
# On Google Cloud, up.sh hands it to the server, which runs it as root at every boot. Anywhere else:
#   sudo deploy/gcp/server.sh
set -euo pipefail
REPO="${REPO:-https://github.com/soumyadeepSaha/xyz}"
APP="${APP:-/opt/dhamaka}"
trap 'echo "DHAMAKA FAILED at line $LINENO"' ERR

# Google's metadata server tells a machine about itself; on other machines these answers are empty.
meta() { curl -fsS -m 3 -H 'Metadata-Flavor: Google' "http://metadata.google.internal/computeMetadata/v1/instance/$1" 2>/dev/null || true; }

if ! command -v docker >/dev/null; then
  mkdir -p /etc/docker
  echo '{ "log-driver": "local" }' >/etc/docker/daemon.json # this driver throws old logs away by itself
  curl -fsSL https://get.docker.com | sh
fi
command -v git >/dev/null || { apt-get update -q && apt-get install -y -q git; }

if [ -d "$APP/.git" ]; then
  [ "${UPDATE:-yes}" = no ] || git -C "$APP" pull --ff-only
else
  git clone "$REPO" "$APP"
fi
cd "$APP"

ip="${SITE_IP:-$(meta network-interfaces/0/access-configs/0/external-ip)}"
[ -n "$ip" ] || ip="$(curl -fsS https://api.ipify.org)"
host="${SITE_HOST:-${ip//./-}.sslip.io}" # sslip.io turns 1-2-3-4.sslip.io into 1.2.3.4, so no domain is needed
demo="${DEMO_TOKEN:-$(meta attributes/demo-token)}"
new_secret() { openssl rand -hex 24; }

umask 077
touch .env
keep() { grep -m1 "^$1=" .env | cut -d= -f2- || true; } # secrets survive updates
jwt="$(keep JWT_SECRET)" internal="$(keep INTERNAL_JWT_SECRET)" db="$(keep POSTGRES_PASSWORD)" old_demo="$(keep DEMO_TOKEN)"
cat >.env.new <<END
COMPOSE_FILE=docker-compose.yml:docker-compose.live.yml
SITE_HOST=$host
DEMO_TOKEN=${demo:-${old_demo:-$(new_secret)}}
JWT_SECRET=${jwt:-$(new_secret)}
INTERNAL_JWT_SECRET=${internal:-$(new_secret)}
POSTGRES_PASSWORD=${db:-$(new_secret)}
END
mv .env.new .env

docker compose build
for try in 1 2 3; do # a port can still be held for a moment by something that is just stopping
  docker compose up -d --remove-orphans && break
  [ "$try" -lt 3 ] || { echo "The containers do not start. Who has the web ports:"; ss -ltnup '( sport = :80 or sport = :443 )'; false; }
  docker compose rm -sf caddy # after a failed start Docker would bring it back without its ports
  sleep 10
done
docker image prune -f >/dev/null

echo "waiting for the services"
for _ in $(seq 90); do
  curl -fsS -m 3 http://127.0.0.1/ready >/dev/null 2>&1 && break
  sleep 2
done
curl -fsS -m 3 http://127.0.0.1/ready
site="https://$host"
if [ "${VERIFY:-yes}" = yes ]; then
  echo "waiting for the certificate"
  for _ in $(seq 60); do
    curl -fsS -m 5 "$site/health" >/dev/null 2>&1 && break
    sleep 2
  done
  curl -fsS -m 5 "$site/health" >/dev/null 2>&1 || {
    echo "No certificate yet. Caddy keeps trying; until then the site answers on plain http://$ip"
    site="http://$ip"
  }
  docker compose run --rm --no-deps -T gateway verify "$site" # the judges' steps, from outside
fi
echo "DHAMAKA READY $site"
