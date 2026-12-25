#!/bin/sh
# Run a broker suite against a disposable Docker container.
set -eu
cd "$(dirname "$0")/.."
kind=${1:?specify nats}
container=
restarted=
accounts=
trap 'for c in $container $restarted $accounts; do docker rm -fv "$c" >/dev/null; done' EXIT
case "$kind" in
    nats)
        image=nats:2.12.15-alpine@sha256:b270f5e2428354c0335612694d7dd2fb588148e567a5757fdff325ef9c9332e6
        container=$(docker run -d --rm -p 127.0.0.1::4222 -p 127.0.0.1::8222 "$image" -js -m 8222)
        # The restart test stops and starts this one, so it has no --rm.
        restarted=$(docker run -d -p 127.0.0.1::4222 "$image" -js)
        export NATS_RESTART_CONTAINER="$restarted"
        # The accounts test restarts this one, too.
        accounts=$(docker run -d -p 127.0.0.1::4222 -v "$PWD/nats/testdata:/config:ro" "$image" -c /config/accounts.conf)
        export NATS_ACCOUNTS_CONTAINER="$accounts"
        host=$(docker port "$container" 4222/tcp)
        monitor=$(docker port "$container" 8222/tcp)
        export NATS_URL="nats://$host"
        curl -fsS --retry 30 --retry-delay 1 --retry-connrefused "http://$monitor/healthz" >/dev/null
        ;;
    *) exit 2 ;;
esac
(cd "$kind" && go test -count=1 -tags=integration -run=TestIntegration ./...)
