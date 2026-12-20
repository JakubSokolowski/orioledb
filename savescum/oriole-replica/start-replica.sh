#!/bin/sh
set -eu
PGDATA="${PGDATA:-/var/lib/postgresql/data/pgdata}"
mkdir -p "$PGDATA" /var/run/postgresql
chown -R postgres:postgres "$PGDATA" /var/run/postgresql
chmod 700 "$PGDATA"

if [ ! -s "$PGDATA/PG_VERSION" ]; then
  echo "[oriole2] waiting for oriole1..."
  until pg_isready -h oriole1 -p 5432 -U postgres -d oriole >/dev/null 2>&1; do
    sleep 0.1
  done
  find "$PGDATA" -mindepth 1 -delete
  echo "[oriole2] running pg_basebackup from oriole1..."
  su-exec postgres pg_basebackup \
    -h oriole1 -p 5432 -U postgres \
    -D "$PGDATA" \
    -Fp -Xs -R \
    --checkpoint=fast
  cat >> "$PGDATA/postgresql.auto.conf" <<'EOF'
primary_conninfo = 'host=oriole1 port=5432 user=postgres application_name=oriole2 connect_timeout=2'
EOF
  chown postgres:postgres "$PGDATA/postgresql.auto.conf"
  chmod 700 "$PGDATA"
fi

if [ -f "$PGDATA/postmaster.pid" ]; then
  rm -f "$PGDATA/postmaster.pid"
fi

exec su-exec postgres postgres -D "$PGDATA" "$@"
