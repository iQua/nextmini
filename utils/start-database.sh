#!/usr/bin/env bash
# Start a disposable development database using the repository's .env.
set -euo pipefail
cd "$(dirname "$0")/.."
# shellcheck source=../.env
source .env

name=${DATABASE_CONTAINER_NAME:-nextmini-database}
port=${DATABASE_URL##*:}
port=${port%%/*}
credentials=${DATABASE_URL%@*}
export POSTGRES_PASSWORD=${credentials#*://*:}
if [[ ! $port =~ ^[0-9]+$ || -z $POSTGRES_PASSWORD || $POSTGRES_PASSWORD == password ]]; then
  echo "Set the PostgreSQL port and password in .env before starting the database." >&2
  exit 1
fi

if ! docker info >/dev/null 2>&1; then
  echo "Docker is unavailable. Check that the daemon is running." >&2
  exit 1
fi

# A matching name alone does not establish ownership, even for a stopped container.
if id=$(docker container inspect -f '{{.Id}}' "$name" 2>/dev/null); then
  owner=$(docker inspect -f '{{index .Config.Labels "org.nextmini.database"}}' "$id")
  binding=$(docker inspect -f '{{range index .HostConfig.PortBindings "5432/tcp"}}{{.HostIp}}:{{.HostPort}}{{end}}' "$id")
  if [[ $owner != development || $binding != "127.0.0.1:$port" ]]; then
    echo "Refusing to reuse '$name'. Check its owner and loopback port binding." >&2
    exit 1
  fi
  if [[ $(docker inspect -f '{{.State.Running}}' "$id") != true ]]; then
    docker start "$id" >/dev/null
  fi
else
  id=$(docker run -d --name "$name" --label org.nextmini.database=development \
    -e POSTGRES_USER=pgusr -e POSTGRES_PASSWORD -e POSTGRES_DB=nextmini -e TZ=UTC \
    -p "127.0.0.1:$port:5432" postgres:17)
fi

# During initialization PostgreSQL starts a temporary Unix-socket-only server.
SECONDS=0
until docker exec "$id" pg_isready -q -h 127.0.0.1 -U pgusr -d nextmini; do
  if (( SECONDS >= 30 )) || [[ $(docker inspect -f '{{.State.Running}}' "$id") != true ]]; then
    echo "PostgreSQL did not become ready. Check docker logs $id." >&2
    exit 1
  fi
  sleep 1
done
echo "Database '$name' is ready on 127.0.0.1:$port."
