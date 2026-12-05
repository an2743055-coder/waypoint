#!/bin/sh
# Starts PostgreSQL (listening on localhost only), waits until it is ready,
# then runs the live demo on $PORT as an unprivileged user. Stops both on
# SIGTERM.
set -eu

docker-entrypoint.sh postgres \
  -c listen_addresses=127.0.0.1 \
  -c max_connections=50 \
  -c shared_buffers=32MB &
pg=$!

until pg_isready -q -h 127.0.0.1 -U "$POSTGRES_USER"; do
  if ! kill -0 "$pg" 2>/dev/null; then
    echo "start-demo: PostgreSQL exited during startup" >&2
    exit 1
  fi
  sleep 0.5
done

gosu waypoint waypoint demo -addr ":${PORT}" \
  -db "postgres://$POSTGRES_USER:$POSTGRES_PASSWORD@127.0.0.1:5432/$POSTGRES_DB?sslmode=disable" &
app=$!

stopping=0
trap 'stopping=1; kill -TERM "$app" 2>/dev/null || true' TERM INT
status=0
wait "$app" || status=$?
wait "$app" 2>/dev/null || true # a signal cuts the first wait short; let the demo finish stopping
kill -INT "$pg" 2>/dev/null || true
wait "$pg" || true
if [ "$stopping" = 1 ]; then
  exit 0 # asked to stop: a normal end
fi
exit "$status"
