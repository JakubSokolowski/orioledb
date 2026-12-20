#!/bin/sh
set -eu
PGDATA="${PGDATA:-/var/lib/postgresql/data/pgdata}"
mkdir -p "$PGDATA" /var/run/postgresql
chown -R postgres:postgres "$PGDATA" /var/run/postgresql
chmod 700 "$PGDATA"
if [ -f "$PGDATA/postmaster.pid" ]; then
  rm -f "$PGDATA/postmaster.pid"
fi
exec /usr/local/bin/docker-entrypoint.sh "$@"
