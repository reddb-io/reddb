#!/bin/bash
# usage: run.sh <red with symbols> <output folder>   (GitHub runner, own test data)
R=$(realpath "$1"); O=$(realpath "$2"); H=$(dirname "$(realpath "$0")"); W=$(mktemp -d); PORT=5050
sudo sysctl -qw kernel.perf_event_paranoid=-1 kernel.kptr_restrict=0
start() { rm -rf "$W/d"; mkdir -p "$W/d"; REDDB_DURABILITY="${DUR:-async_window(1000)}" REDDB_VAULT=false REDDB_REQUIRE_AUTH=false REDDB_AUTH=false REDDB_SLOW_QUERY_THRESHOLD_MS=1000 REDDB_SLOW_QUERY_SAMPLE_PCT=0 \
  taskset -c 0,1 "$R" server --role standalone --no-auth --http --path "$W/d/reddb.rdb" --workers 2 --http-bind 127.0.0.1:5000 --wire-bind 127.0.0.1:$PORT > "$O/server.log" 2>&1 & 
  P=$!; for _ in $(seq 100); do curl -sf -o /dev/null http://127.0.0.1:5000/health && break; sleep .2; done; sleep 1; }
stop() { kill -9 $P; wait $P 2>/dev/null; }
C="taskset -c 2,3 python3 $H/client.py $PORT"
{ lscpu | grep -E "Model name|^CPU\(s\)|L3"; uname -r; df -T "$W" | tail -1
for i in 1 2 3; do start; $C 200 txn $P; stop; done
start; $C 20 txn > /dev/null; for k in txn plain table; do $C 1500 $k $P; done; $C 60 put $P; $C 1000 one $P; stop
echo "--- strict"; DUR=strict start; $C 20 txn > /dev/null; $C 500 txn $P; stop
redis-server --port 6390 --dir "$W" --save "" --appendonly yes --appendfsync everysec > /dev/null 2>&1 & Q=$!; sleep 1; taskset -c 2,3 python3 $H/redis_batches.py 6390 1500; kill $Q
} 2>&1 | tee "$O/speed.txt"
# where the processor time goes
start; $C 20 txn > /dev/null; (sleep .3; exec sudo "$PERF" record -q -e cpu-clock -F 9973 -g -p $P -o "$O/perf.data" -- sleep 25) & sleep 2; $C 6000 txn $P | tee "$O/while-perf.txt"; wait %2 2>/dev/null; sudo pkill -INT perf; sleep 3; stop
sudo chown "$USER" "$O/perf.data"; "$PERF" script -i "$O/perf.data" -F comm,tid,ip,sym --no-inline > "$O/perf.txt" 2>"$O/perf.err"; rm -f "$O/perf.data"; ls -la "$O"
# allocations: number, bytes and callers
for k in txn table; do start; $C 20 $k > /dev/null; sed "s|RED|$R|g; s|PID|$P|g" "$H/alloc.bt" > "$O/alloc.bt"; (sudo BPFTRACE_MAX_MAP_KEYS=200000 BPFTRACE_MAP_KEYS_MAX=200000 bpftrace "$O/alloc.bt" > "$O/alloc-$k.txt" 2> "$O/alloc-$k.err") & sleep 25; $C 100 $k | tee -a "$O/while-alloc.txt"; sudo pkill -INT bpftrace; sleep 15; stop; done
# where a server thread sleeps, and who it waits for
start; $C 20 txn > /dev/null; sed "s|RED|$R|g; s|PID|$P|g" "$H/sleep.bt" > "$O/sleep.bt"; (sudo BPFTRACE_MAX_MAP_KEYS=200000 BPFTRACE_MAP_KEYS_MAX=200000 bpftrace "$O/sleep.bt" > "$O/sleep.txt" 2> "$O/sleep.err") & sleep 20; $C 2000 txn $P | tee "$O/while-sleep.txt"; sudo pkill -INT bpftrace; sleep 15; stop
start; $C 20 txn > /dev/null; sudo timeout 30 strace -c -f -p $P -o "$O/strace.txt" & sleep 3; $C 1000 txn > "$O/while-strace.txt"; sudo pkill -INT strace; sleep 2; stop
sudo chown -R "$USER" "$O"; python3 "$H/lines.py" "$R" "$O"
