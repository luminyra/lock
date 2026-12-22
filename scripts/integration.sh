#!/bin/sh
# Run the contract and fault suites of the stores against disposable
# PostgreSQL, Redis and NATS servers in Docker. The tests stop and start
# these containers. Arguments go to go test, such as -run=TestRedis.
set -eu
cd "$(dirname "$0")/.."
ids=
cleanup() {
    for id in $ids; do docker rm -fv "$id" >/dev/null || true; done
}
trap cleanup EXIT
trap 'exit 1' INT TERM

LOCK_POSTGRES=$(docker run -d -e POSTGRES_PASSWORD=test -e POSTGRES_DB=lock -p 127.0.0.1::5432 postgres:18.7@sha256:64c8b0d31e4ab6ea665e8426ea406a94bf52de3c05b3a4a8bf713704eefa9328)
ids="$LOCK_POSTGRES"
# Without persistence, to show what a Redis restart loses.
LOCK_REDIS=$(docker run -d -p 127.0.0.1::6379 redis:8-alpine@sha256:7c001f908c1ff6b7cb87fabf75dce17abea4de0f4a4a1e26d94a43a7c2a4ddb2 redis-server --save '' --appendonly no)
ids="$ids $LOCK_REDIS"
LOCK_NATS=$(docker run -d -p 127.0.0.1::4222 nats:2.12-alpine@sha256:b270f5e2428354c0335612694d7dd2fb588148e567a5757fdff325ef9c9332e6 -js -sd /data)
ids="$ids $LOCK_NATS"
export LOCK_POSTGRES LOCK_REDIS LOCK_NATS

ready() {
    id=$1
    shift
    attempts=90
    until docker exec "$id" "$@" >/dev/null 2>&1; do
        attempts=$((attempts-1))
        if [ "$attempts" -eq 0 ]; then docker logs "$id"; exit 1; fi
        sleep 1
    done
}
ready "$LOCK_POSTGRES" pg_isready -h 127.0.0.1 -U postgres -d lock
ready "$LOCK_REDIS" redis-cli ping
ready "$LOCK_NATS" nc -z 127.0.0.1 4222

cd integration
GOWORK=off ${GO:-go} test -race -count=1 -timeout=20m -tags=integration -v "$@" ./...
