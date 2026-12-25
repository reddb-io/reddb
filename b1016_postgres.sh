#!/usr/bin/env bash
# b1016_postgres.sh SERVER_CPUS CLIENT_CPUS   The load of b1016_load.py on PostgreSQL 18: 4 clients with one-row UPDATEs in the last fifth
# of 1 million rows, alone, beside 1 client and beside 4 clients that change 2,000 rows per statement in the other fifths. 60 s per case.
# A fresh, throwaway server per case with full durability (fsync and synchronous_commit stay on). Needs initdb, pg_ctl, psql, pgbench in PATH.
set -euo pipefail
S=$1 C=$2 PORT=45790 MANY=${STATEMENT_ROWS:-2000} PART=200000
D=$(mktemp -d); trap 'pg_ctl -D "$D/data" -m immediate stop >/dev/null 2>&1 || true; rm -rf "$D"' EXIT
sql() { psql -X -q -t -A -h 127.0.0.1 -p $PORT -U lab -d postgres -c "$1"; }
for LARGE in 0 1 4; do
  rm -rf "$D/data"; initdb -D "$D/data" -U lab -A trust >/dev/null
  # 2 GiB of memory, as the other server gets.
  printf '%s\n' "port=$PORT" "listen_addresses='127.0.0.1'" "unix_socket_directories='$D'" "shared_buffers=512MB" "effective_cache_size=1536MB" "max_wal_size=4GB" "log_checkpoints=on" >> "$D/data/postgresql.conf"
  taskset -c "$S" pg_ctl -D "$D/data" -l "$D/log" -w start >/dev/null
  sql "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, note TEXT NOT NULL)"
  sql "INSERT INTO t SELECT i, 0, 'made up text that is as long as a short note, about eighty characters in a row ...' FROM generate_series(0, 999999) i"
  sql "VACUUM ANALYZE t"; sql "CHECKPOINT"
  printf '%s\n' "\\set k random($((4 * PART)), $((5 * PART - 1)))" "UPDATE t SET n = n + 1 WHERE id = :k;" > "$D/one.sql"
  # Every client keeps to its own fifth, so large ones never meet.
  printf '%s\n' "\\set f :client_id * $PART + random(0, $((PART - MANY)))" "UPDATE t SET n = n + 1 WHERE id >= :f AND id < :f + $MANY;" > "$D/many.sql"
  pushd "$D" >/dev/null; rm -f one.[0-9]* many.[0-9]*
  many=; if [ $LARGE -gt 0 ]; then taskset -c "$C" pgbench -h 127.0.0.1 -p $PORT -U lab -n -M simple -c $LARGE -j $LARGE -T 60 -f many.sql -l --log-prefix=many postgres > many.txt & many=$!; fi
  taskset -c "$C" pgbench -h 127.0.0.1 -p $PORT -U lab -n -M simple -c 4 -j 4 -T 60 -f one.sql -l --log-prefix=one postgres > one.txt
  [ -z "$many" ] || wait $many
  for kind in one many; do
    { cat $kind.[0-9]* 2>/dev/null || true; } | awk '{print $3 / 1000}' | sort -n | awk -v kind=$kind -v large=$LARGE '{v[NR] = $1} END {if (NR) printf "PG large_clients=%s %s count=%d per_s=%.0f p50_ms=%.2f p99_ms=%.1f most_ms=%.1f\n", large, kind, NR, NR / 60, v[int(NR / 2) + 1], v[int(NR * .99) + 1 > NR ? NR : int(NR * .99) + 1], v[NR]}'
  done
  # The sum has to be what the answers say.
  ones=$(cat one.[0-9]* | wc -l); large=$(cat many.[0-9]* 2>/dev/null | wc -l || true); popd >/dev/null
  [ "$(sql 'SELECT sum(n) FROM t')" = "$((ones + large * MANY))" ] && echo "PG large_clients=$LARGE right" || { echo "PG large_clients=$LARGE WRONG SUM"; exit 1; }
  pg_ctl -D "$D/data" -m fast -w stop >/dev/null
done
