#!/bin/sh
# Run as an unprivileged user with PostgreSQL binaries in PATH.
# With no argument this starts two PostgreSQL clusters. A RedDB executable
# argument replaces the publisher. Both modes use fresh data and loopback.
set -eu
lab=$(mktemp -d)
pub_port=${PG_TEST_PUBLISHER_PORT:-55438}
sub_port=${PG_TEST_SUBSCRIBER_PORT:-55439}
red_pid=
cleanup() {
  if [ -f "$lab/sub/postmaster.pid" ]; then pg_ctl -D "$lab/sub" -m immediate -w stop >/dev/null; fi
  if [ -f "$lab/pub/postmaster.pid" ]; then pg_ctl -D "$lab/pub" -m immediate -w stop >/dev/null; fi
  if [ -n "$red_pid" ]; then kill "$red_pid" 2>/dev/null || true; wait "$red_pid" 2>/dev/null || true; fi
  if [ "${1:-0}" -ne 0 ]; then
    for log in "$lab/pub.log" "$lab/sub.log"; do
      if [ -f "$log" ]; then tail -n 30 "$log" >&2; fi
    done
  fi
  rm -rf "$lab"
}
trap 'cleanup $?' EXIT
umask 077
password=$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')
printf '%s\n' "$password" >"$lab/password"
export PGPASSFILE="$lab/pgpass" PGCONNECT_TIMEOUT=3
printf '127.0.0.1:*:*:postgres:%s\n' "$password" >"$PGPASSFILE"
start_pg() {
  initdb -U postgres -D "$1" -A scram-sha-256 --pwfile="$lab/password" >/dev/null
  pg_ctl -D "$1" -o "-h 127.0.0.1 -k $lab -p $2 -c wal_level=logical" -l "$1.log" -w start >/dev/null
}
if [ "$#" -eq 0 ]; then
  start_pg "$lab/pub" "$pub_port"
  pub_db=postgres
else
  REDDB_BOOTSTRAP_PRESET=production REDDB_USERNAME=postgres REDDB_PASSWORD="$password" \
    REDDB_BOOTSTRAP_CERT_OUT="$lab/bootstrap.pem" REDDB_PG_AUTH_METHOD=scram-sha-256 \
    "$1" server --role primary --require-auth --no-log-file --path "$lab/test.rdb" --pg-bind "127.0.0.1:$pub_port" \
    --http-bind 127.0.0.1:0 --grpc-bind 127.0.0.1:0 --wire-bind 127.0.0.1:0 >"$lab/pub.log" 2>&1 &
  red_pid=$!
  pub_db=reddb
fi
source_uri="postgres://postgres@127.0.0.1:$pub_port/$pub_db"
pub() { psql -XqAt -v ON_ERROR_STOP=1 -d "$source_uri" "$@"; }
sub() { psql -XqAt -v ON_ERROR_STOP=1 -d "postgres://postgres@127.0.0.1:$sub_port/postgres" "$@"; }
await_value() {
  ticks=0
  while [ "$(sub -c "$1")" != "$2" ]; do
    ticks=$((ticks + 1))
    if [ "$ticks" -ge 200 ]; then echo "subscriber timed out waiting for $2" >&2; exit 1; fi
    sleep 0.1
  done
}
if [ -n "$red_pid" ]; then
  ticks=0
  until pub -c 'SELECT 1' >/dev/null 2>&1; do
    kill -0 "$red_pid"
    ticks=$((ticks + 1))
    [ "$ticks" -lt 200 ] || exit 1
    sleep 0.1
  done
fi
psql --version
psql -XqAt -v ON_ERROR_STOP=1 -d "$source_uri?replication=database" -c 'IDENTIFY_SYSTEM'
pg_recvlogical -d "$source_uri" --create-slot --slot=probe --plugin=pgoutput
pg_recvlogical -d "$source_uri" --drop-slot --slot=probe
start_pg "$lab/sub" "$sub_port"
table='CREATE TABLE wire_items (tenant_id text, id integer, label text NOT NULL, PRIMARY KEY (tenant_id,id))'
pub -c "$table"
sub -c "$table"
pub -c 'CREATE TABLE private_items (id integer PRIMARY KEY)'
sub -c 'CREATE TABLE private_items (id integer PRIMARY KEY)'
if psql -XqAt -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -d "$source_uri?replication=database" \
  -c 'BEGIN READ ONLY ISOLATION LEVEL REPEATABLE READ' -c 'UPDATE private_items SET id=7 WHERE id=6' >"$lab/readonly.log" 2>&1; then
  echo 'replication snapshot accepted a write' >&2; exit 1
fi
grep -q '25006' "$lab/readonly.log" || { cat "$lab/readonly.log" >&2; exit 1; }
pub -c "INSERT INTO wire_items VALUES ('alpha',1,'snapshot'),('beta',1,'same key in other tenant')"
pub -c 'CREATE PUBLICATION wire_pub FOR TABLE wire_items'
# The subscriber's worker reads this temporary passfile on reconnect too.
sub -c "CREATE SUBSCRIPTION wire_sub CONNECTION 'host=127.0.0.1 port=$pub_port dbname=$pub_db user=postgres passfile=$PGPASSFILE' PUBLICATION wire_pub"
await_value "SELECT srsubstate FROM pg_subscription_rel WHERE srrelid='wire_items'::regclass" r
await_value "SELECT label FROM wire_items WHERE tenant_id='alpha' AND id=1" snapshot

sub -c 'ALTER SUBSCRIPTION wire_sub DISABLE'
await_value 'SELECT count(*) FROM pg_stat_subscription WHERE pid IS NOT NULL' 0
pub -c "BEGIN; INSERT INTO wire_items VALUES ('alpha',2,'aborted'); ROLLBACK"
pub -c "BEGIN; SAVEPOINT s; UPDATE wire_items SET id=9 WHERE tenant_id='beta' AND id=1; ROLLBACK TO s; COMMIT"
pub -c "BEGIN; UPDATE wire_items SET id=3 WHERE tenant_id='alpha' AND id=1; INSERT INTO wire_items VALUES ('alpha',4,'commit'); COMMIT"
pub -c "BEGIN; UPDATE wire_items SET tenant_id='gamma' WHERE tenant_id='alpha' AND id=3; DELETE FROM wire_items WHERE tenant_id='gamma' AND id=3; COMMIT"
pub -c 'INSERT INTO private_items VALUES (7)'
pub -c "INSERT INTO wire_items VALUES ('alpha',5,'barrier')"
sub -c 'ALTER SUBSCRIPTION wire_sub ENABLE'
await_value "SELECT string_agg(tenant_id || id::text || '=' || label, ',' ORDER BY tenant_id,id) FROM wire_items" 'alpha4=commit,alpha5=barrier,beta1=same key in other tenant'
await_value 'SELECT count(*) FROM private_items' 0
sub -c 'DROP SUBSCRIPTION wire_sub'
echo 'passed snapshot, commit, rollback, savepoint, composite key changes, delete, publication filtering and resume'
