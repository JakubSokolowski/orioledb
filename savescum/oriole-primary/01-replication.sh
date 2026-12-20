#!/bin/sh
set -eu
cat >> "$PGDATA/pg_hba.conf" <<'EOF'
host replication all all trust
host all all all trust
EOF
