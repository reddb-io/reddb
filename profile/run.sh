#!/bin/bash
# usage: run.sh <red with symbols> <output folder>   (GitHub runner, own test data)
R=$(realpath "$1"); O=$(realpath "$2"); H=$(dirname "$(realpath "$0")"); W=$(mktemp -d); HP=5000
sudo sysctl -qw kernel.perf_event_paranoid=-1 kernel.kptr_restrict=0
start() { REDDB_VAULT=false REDDB_REQUIRE_AUTH=false REDDB_AUTH=false REDDB_SLOW_QUERY_THRESHOLD_MS=100000 REDDB_SLOW_QUERY_SAMPLE_PCT=0 \
  taskset -c 0,1 "$R" server --role standalone --no-auth --http --path "$W/d/reddb.rdb" --workers 2 --http-bind 127.0.0.1:$HP --wire-bind 127.0.0.1:5050 >> "$O/server.log" 2>&1 &
  P=$!; for _ in $(seq 100); do curl -sf -o /dev/null http://127.0.0.1:$HP/health && break; sleep .2; done; sleep 1; }
term() { kill -TERM $P; wait $P 2>/dev/null; }
C="taskset -c 2,3 python3 $H/drive.py $HP"
metrics() { curl -s http://127.0.0.1:$HP/metrics | grep -E "^reddb_(ts_clock|hypertable)" ; }
mkdir -p "$W/d"; start; $C load; term; start
{ lscpu | grep -E "Model name|^CPU\(s\)|L3"
echo "--- loaded, normal stop, start"; for k in count8 average3 last10 all; do $C $k 40 $P; done; metrics
echo "--- two minutes later"; sleep 120; $C count8 40 $P; metrics
} 2>&1 | tee "$O/speed.txt"
for k in count8 average3 last10; do
  (exec sudo "$PERF" record -q -e cpu-clock -F 9973 -g -p $P -o "$O/perf.data" -- sleep 16) & sleep 1; $C $k 100000 $P 14 | tee -a "$O/while-perf.txt"; wait %1 2>/dev/null; sleep 2
  mkdir -p "$O/$k"; sudo chown "$USER" "$O/perf.data"; "$PERF" script -i "$O/perf.data" -F comm,tid,ip,sym --no-inline > "$O/$k/perf.txt" 2> "$O/$k/perf.err"; rm -f "$O/perf.data"; python3 "$H/lines.py" "$R" "$O/$k"; gzip -f "$O/$k/perf.txt"
done
for k in count8 average3 last10; do sed "s|RED|$R|g; s|PID|$P|g" "$H/alloc.bt" > "$O/alloc.bt"; (sudo BPFTRACE_MAX_MAP_KEYS=200000 BPFTRACE_MAP_KEYS_MAX=200000 bpftrace "$O/alloc.bt" > "$O/$k/alloc.txt" 2> "$O/$k/alloc.err") & sleep 20; $C $k 5 | tee -a "$O/while-alloc.txt"; sudo pkill -INT bpftrace; sleep 10; done
sed "s|RED|$R|g; s|PID|$P|g" "$H/sleep.bt" > "$O/sleep.bt"
for k in count8 average3 last10; do (sudo BPFTRACE_MAX_MAP_KEYS=200000 BPFTRACE_MAP_KEYS_MAX=200000 bpftrace "$O/sleep.bt" > "$O/$k/sleep.txt" 2> "$O/$k/sleep.err") & sleep 15; $C $k 60 $P | tee -a "$O/while-sleep.txt"; sudo pkill -INT bpftrace; sleep 10; done
{ echo "--- after POST /checkpoint"; $C checkpoint; for k in count8 average3 last10 all; do $C $k 40 $P; done; metrics; } 2>&1 | tee -a "$O/speed.txt"
term; sudo chown -R "$USER" "$O"
