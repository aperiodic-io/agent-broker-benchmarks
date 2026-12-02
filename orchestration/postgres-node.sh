#!/bin/bash
# Node 0 is the primary; nodes 1 and 2 are streaming standbys cloned from it.
# The primary's commit waits for its own WAL flush and a flush on ANY 1 of the
# two standbys (synchronous_commit=on), so an acknowledged row is on stable
# storage on two of three nodes.
set -euo pipefail
node=$1
port=$2
primary_port=$3
data=/bench/data$node/pg
mkdir -p "$data"
chown postgres:postgres "$data"
chmod 700 "$data"
export PGPASSWORD=$POSTGRES_PASSWORD
if [ "$node" = 0 ]; then
  pwfile=$(mktemp)
  echo "$POSTGRES_PASSWORD" > "$pwfile"
  chown postgres "$pwfile"
  gosu postgres initdb -D "$data" -U postgres --pwfile="$pwfile" --auth=scram-sha-256 >/dev/null
  rm -f "$pwfile"
  cat /bench/postgres-primary.conf >> "$data/postgresql.conf"
  echo "host replication postgres 127.0.0.1/32 scram-sha-256" >> "$data/pg_hba.conf"
else
  until gosu postgres env PGPASSWORD="$PGPASSWORD" pg_basebackup -h 127.0.0.1 -p "$primary_port" -U postgres \
      -D "$data" -X stream >/dev/null 2>&1; do
    rm -rf "${data:?}"/*
    sleep 1
  done
  touch "$data/standby.signal"
  echo "primary_conninfo = 'host=127.0.0.1 port=$primary_port user=postgres password=$PGPASSWORD application_name=node$node'" \
    >> "$data/postgresql.auto.conf"
  chown postgres:postgres "$data/standby.signal" "$data/postgresql.auto.conf"
fi
exec gosu postgres postgres -D "$data" -c port="$port" -c listen_addresses=127.0.0.1
