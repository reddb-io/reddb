#!/usr/bin/env bash
# b1016_same_client.sh RED...   B-1016 with the same client (pgbench, simple protocol) for every server: PostgreSQL 18 and each program RED.
# 4 clients with one-row UPDATEs in the last fifth of 1 million rows: alone, beside 1 and beside 4 clients that change STATEMENT_ROWS rows
# per statement in the other fifths. SECONDS_EACH s per case, TURNS turns, every second turn in the other order. A fresh server per case.
# Full durability on both sides. Needs initdb, pg_ctl, psql, pgbench, python3, curl in PATH. SERVER_CPUS and CLIENT_CPUS must not overlap.
set -uo pipefail
S=${SERVER_CPUS:-0,1} C=${CLIENT_CPUS:-2,3} MANY=${STATEMENT_ROWS:-2000} T=${SECONDS_EACH:-60} TURNS=${TURNS:-2} PART=200000 PG=45790 HTTP=45796 bad=0
D=$(mktemp -d /tmp/b1016-XXXXXX); pid=
stop() { [ -d "$D/data" ] && pg_ctl -D "$D/data" -m immediate stop >/dev/null 2>&1; [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null && wait "$pid" 2>/dev/null; pid=; rm -rf "$D/data" "$D/red"; }
trap 'stop; rm -rf "$D"' EXIT
sql() { psql -X -q -t -A -v ON_ERROR_STOP=1 -h 127.0.0.1 -p $PG -U lab -d postgres "$@"; }
lscpu | grep "Model name"; free -m | head -2; df -hT /tmp; sha256sum "$@"; postgres --version; pgbench --version

# The same INSERTs of 500 rows for every server.
python3 - "$D/rows.sql" <<'E'
import sys
note = "made up text that is as long as a short note, about eighty characters in a row ..."
with open(sys.argv[1], "w") as f:
    f.write("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, note TEXT NOT NULL);\n")
    for s in range(0, 1000000, 500):
        f.write("INSERT INTO t (id, n, note) VALUES " + ",".join(f"({i}, 0, '{note}')" for i in range(s, s + 500)) + ";\n")
E
printf '%s\n' "\\set k random($((4 * PART)), $((5 * PART - 1)))" "UPDATE t SET n = n + 1 WHERE id = :k;" > "$D/one.sql"
# Every client keeps to its own fifth, so large ones never meet.
printf '%s\n' "\\set f :client_id * $PART + random(0, $((PART - MANY)))" "UPDATE t SET n = n + 1 WHERE id >= :f AND id < :f + $MANY;" > "$D/many.sql"

start() {
  if [ "$1" = postgres ]; then
    initdb -D "$D/data" -U lab -A trust >/dev/null
    # 2 GiB of memory, as the other server gets.
    printf '%s\n' "port=$PG" "listen_addresses='127.0.0.1'" "unix_socket_directories='$D'" "shared_buffers=512MB" "effective_cache_size=1536MB" "max_wal_size=4GB" >> "$D/data/postgresql.conf"
    taskset -c "$S" pg_ctl -D "$D/data" -l "$D/log" -w start >/dev/null
  else
    mkdir "$D/red"; REDDB_MEMORY_BUDGET=$((2 << 30)) RUST_LOG=info taskset -c "$S" "$1" server --path "$D/red/data.rdb" --http-bind 127.0.0.1:$HTTP --grpc-bind 127.0.0.1:$((HTTP + 1)) --wire-bind 127.0.0.1:$((HTTP + 2)) --pg-bind 127.0.0.1:$PG > "$D/log" 2>&1 & pid=$!
    for _ in $(seq 300); do sql -c "SELECT 1" >/dev/null 2>&1 && break; sleep 0.2; done
  fi
}

case_() {
  local name=$1 large=$2 many= kind; stop; start "$name" || return 1
  taskset -c "$C" psql -X -q -v ON_ERROR_STOP=1 -h 127.0.0.1 -p $PG -U lab -d postgres -f "$D/rows.sql" >/dev/null || return 1
  if [ "$name" = postgres ]; then sql -c "VACUUM ANALYZE t"; sql -c "CHECKPOINT"
  else for _ in $(seq 300); do curl -sf -X POST -d '{}' http://127.0.0.1:$HTTP/checkpoint >/dev/null && break; sleep 1; done
    sed 's/\x1b\[[0-9;]*m//g' "$D/log" | grep -oE '(storage_tier|baseline_fsync_us|group_commit_window_us)=\S+' | tr '\n' ' '; echo; fi
  pushd "$D" >/dev/null; rm -f one.[0-9]* many.[0-9]*
  if [ "$large" -gt 0 ]; then taskset -c "$C" pgbench -h 127.0.0.1 -p $PG -U lab -n -M simple -c "$large" -j "$large" -T $T -f many.sql -l --log-prefix=many postgres > many.txt 2>&1 & many=$!; fi
  taskset -c "$C" pgbench -h 127.0.0.1 -p $PG -U lab -n -M simple -c 4 -j 4 -T $T -f one.sql -l --log-prefix=one postgres > one.txt 2>&1; local code=$?
  if [ -n "$many" ]; then wait "$many" || code=1; fi
  [ $code = 0 ] || tail -5 one.txt many.txt 2>/dev/null
  for kind in one many; do
    { cat $kind.[0-9]* 2>/dev/null || true; } | awk '{print $3 / 1000}' | sort -n | awk -v s="$name" -v kind=$kind -v large="$large" -v t=$T '{v[NR] = $1} END {if (NR) printf "SAME %s large_clients=%s %s count=%d per_s=%.1f p50_ms=%.2f p99_ms=%.1f most_ms=%.1f\n", s, large, kind, NR, NR / t, v[int((NR + 1) / 2)], v[int((NR * 99 + 99) / 100)], v[NR]}'
  done
  # The sum has to be what the answers say.
  local ones=$(cat one.[0-9]* 2>/dev/null | wc -l) larges=$(cat many.[0-9]* 2>/dev/null | wc -l) total; popd >/dev/null
  total=$(sql -c 'SELECT SUM(n) AS total FROM t')
  if [ $code = 0 ] && [ "${total%.0}" = "$((ones + larges * MANY))" ]; then echo "SAME $name large_clients=$large right"; else echo "SAME $name large_clients=$large NOT RIGHT: exit $code, sum $total, answers $((ones + larges * MANY))"; return 1; fi
}

for turn in $(seq $TURNS); do
  echo "TURN $turn"; order=(postgres "$@")
  if [ $((turn % 2)) = 0 ]; then order=($(printf '%s\n' "${order[@]}" | tac)); fi
  for large in 0 1 4; do for name in "${order[@]}"; do case_ "$name" $large || bad=1; done; done
done
exit $bad
