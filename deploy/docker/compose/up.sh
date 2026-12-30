#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Starts a leader and two workers with Docker Compose, enrolls the workers and gives them a
# pipeline. Needs the image `tributary:dev` (see docs/deployment.md) and openssl.
set -euo pipefail
cd "$(dirname "$0")"
export TRIBUTARY_UID="$(id -u)" TRIBUTARY_GID="$(id -g)"
mkdir -p data/leader data/worker-1 data/worker-2
[ -f data/jwt.pem ] || openssl ecparam -name prime256v1 -genkey -noout | openssl pkcs8 -topk8 -nocrypt -out data/jwt.pem
chmod 600 data/jwt.pem
docker compose up -d leader
for _ in $(seq 1 120); do docker compose ps leader --format '{{.Health}}{{.State}}' | grep -q running && curl -fsS -o /dev/null http://127.0.0.1:9464/ready && break; sleep 1; done
cli() { docker compose run --rm -T cli "$@"; }
# The leader created its first admin (ops@example.com); mint a revocable API token for it.
export TRIBUTARY_ADMIN_TOKEN="$(cli fleet api-token-create --key-file /etc/tributary/jwt.pem --user ops@example.com --name compose --roles admin --ttl 7d 2>/dev/null)"
export ENROLL_TOKEN="$(cli fleet token-create --label role=edge --max-uses 2 --ttl 1h)"
cli fleet apply --fragment /fleet/fragment.yaml --group /fleet/group.yaml
docker compose up -d worker-1 worker-2
echo "token for the CLI:  export TRIBUTARY_ADMIN_TOKEN=$TRIBUTARY_ADMIN_TOKEN"
echo "then:  docker compose run --rm cli fleet nodes"
