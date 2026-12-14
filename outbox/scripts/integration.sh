#!/bin/sh
# Run the SQL relay and transactional deduplication suites on disposable servers.
set -eu
pg=
my=
cleanup() {
    if [ -n "$pg" ]; then docker rm -fv "$pg" >/dev/null; fi
    if [ -n "$my" ]; then docker rm -fv "$my" >/dev/null; fi
}
trap cleanup EXIT
pg=$(docker run -d --rm -e POSTGRES_PASSWORD=test -e POSTGRES_DB=outbox -p 127.0.0.1::5432 postgres:17-alpine)
my=$(docker run -d --rm -e MYSQL_ROOT_PASSWORD=test -e MYSQL_ROOT_HOST=% -e MYSQL_DATABASE=outbox -p 127.0.0.1::3306 mysql:8.4)
pg_host=$(docker port "$pg" 5432/tcp)
my_host=$(docker port "$my" 3306/tcp)
attempts=90
until docker exec "$pg" pg_isready -h 127.0.0.1 -U postgres -d outbox >/dev/null 2>&1 &&
    docker exec "$my" mysql -h 127.0.0.1 -uroot -ptest outbox -e 'SELECT 1' >/dev/null 2>&1; do
    attempts=$((attempts-1))
    if [ "$attempts" -eq 0 ]; then docker logs "$pg"; docker logs "$my"; exit 1; fi
    sleep 1
done
export POSTGRES_DSN="postgres://postgres:test@$pg_host/outbox?sslmode=disable"
export MYSQL_DSN="root:test@tcp($my_host)/outbox"
cd "$(dirname "$0")/.."
go test -race -count=1 -tags=integration -run '^TestIntegration' -v ./...
