# vwhere.sh OUTDIR RED   On a GitHub machine: where the time of the three slow vector lines goes. 1 = waiting for the disk, 2 = for a lock or another thread, 3 = for the client, 4 = calculating, 5 = allocating and copying.
# batch: transactions of 100, 1 client. filter: category = one of 8, 1 and 8 clients. all: store 10,000 as in the suite, then the first search.
set -u
O=$1; RED=$2; H=$(dirname "$(readlink -f "$0")"); mkdir -p "$O"; cd "$O" || exit 1
start() { D=$(mktemp -d /var/tmp/vec.XXXXXX); taskset -c 0-$((SERVER_CPUS - 1)) $RED server --role standalone --no-auth --http --path $D/a.rdb --http-bind 127.0.0.1:15900 --wire-bind 127.0.0.1:15950 --http-max-handlers 64 --http-execution-workers 16 > server-$1.log 2>&1 & PID=$!
  for i in $(seq 100); do curl -sf http://127.0.0.1:15900/health > /dev/null && return; sleep 0.2; done; tail server-$1.log; exit 1; }
stop() { kill $PID; wait $PID; rm -rf /var/tmp/vec.*; }
load() { python3 $H/vload.py $PID 15950 15900 $O/$1.jsonl "${@:2}" | sed "s/^/$1 /"; }
export SERVER_CPUS=2 VEC=suite BPFTRACE_MAX_MAP_KEYS=60000 BPFTRACE_MAP_KEYS_MAX=60000 BPFTRACE_CACHE_USER_SYMBOLS=1
echo "== $(uname -r) $(nproc) CPUs, $(grep -m1 'model name' /proc/cpuinfo)"; $RED version
echo "== the disk alone: 4 KiB write and fdatasync"; python3 - <<'P'
import os, time
f = os.open('/var/tmp/sync.test', os.O_CREAT | os.O_WRONLY); t = []
for i in range(400): a = time.perf_counter(); os.pwrite(f, b'x' * 4096, i * 4096); os.fdatasync(f); t.append(time.perf_counter() - a)
t.sort(); print('ms p50', round(t[200] * 1e3, 3), 'p95', round(t[380] * 1e3, 3))
P
echo "=== 1. without a tool"
for r in 1 2 3 4 5; do start plain-$r; load plain-$r single:496:1 single:1504:8 txn100:8000:1 firstw:0:1 searchw:4:1 filterw:4:1 filterw:4:8 nullw:3:1; stop; done
echo "=== 1b. more CPUs for the server, 8 clients (at least 2 CPUs stay for the clients)"
for r in 1 2 3; do for c in 1 2 4 8 16; do [ $((c + 2)) -le $(nproc) ] || continue; export SERVER_CPUS=$c; n=cpus$c-$r; start $n; load $n single:2000:8 txn100:8000:1 txn100:16000:8 firstw:0:1 searchw:4:1 searchw:4:8 filterw:4:1 filterw:4:8; stop; done; done; export SERVER_CPUS=2
cat > where.bt <<'B'
tracepoint:sched:sched_switch /pid == $1/ { @from[tid] = nsecs; @k[tid] = kstack(8); @u[tid] = ustack(14); @c[tid] = comm; }
tracepoint:sched:sched_switch /@from[args->next_pid]/ { $t = args->next_pid; @off[@c[$t], @k[$t], @u[$t]] = sum(nsecs - @from[$t]); @offn[@c[$t], @k[$t], @u[$t]] = count(); delete(@from[$t]); delete(@k[$t]); delete(@u[$t]); }
END { clear(@from); clear(@k); clear(@u); clear(@c); }
B
cat > sys.bt <<'B'
tracepoint:raw_syscalls:sys_enter /pid == $1/ { @at[tid] = nsecs; @id[tid] = args->id; }
tracepoint:raw_syscalls:sys_exit /@at[tid]/ { @ns[comm, @id[tid]] = sum(nsecs - @at[tid]); @n[comm, @id[tid]] = count(); delete(@at[tid]); delete(@id[tid]); }
tracepoint:syscalls:sys_enter_pwrite64 /pid == $1/ { @pw[comm] = sum(args->count); }
END { clear(@at); clear(@id); }
B
cat > alloc.bt <<B
uprobe:$RED:mi_malloc_aligned,uprobe:$RED:mi_zalloc_aligned,uprobe:$RED:mi_malloc,uprobe:$RED:mi_zalloc { @calls[comm] = count(); @bytes[comm] = sum(arg0); @who[ustack(12)] = count(); @whob[ustack(12)] = sum(arg0); }
uprobe:$RED:mi_realloc_aligned,uprobe:$RED:mi_realloc { @recalls[comm] = count(); @rebytes[comm] = sum(arg1); @rewho[ustack(12)] = count(); }
B
part() { # part NAME PHASE CPU-PHASE SETUP...
  local n=$1 p=$2 long=$3; shift 3
  start cpu-$n; load cpu-$n "$@" > /dev/null
  sudo perf record -q -e cpu-clock -F 1999 --call-graph fp -p $PID -o $n.perf -- sleep 600 2>>perf.err & sleep 1; load cpu-$n $long; sudo pkill -INT -x perf; sleep 3; sudo chown $(id -u) $n.perf
  timeout 400 sudo perf script -f -i $n.perf -F comm,tid,time,period,ip,sym 2>>perf.err | gzip > $n.stacks.gz; rm -f $n.perf; stop
  for tool in where sys alloc; do t=$tool-$n; start $t; load $t "$@" > /dev/null
    sudo -E bpftrace -o $t.txt $tool.bt $PID > $t.err 2>&1 & sleep 8; load $t $p; sudo pkill -INT -x bpftrace; for i in $(seq 40); do pgrep -x bpftrace > /dev/null || break; sleep 1; done; sudo pkill -KILL -x bpftrace; head -3 $t.err; stop; done; }
echo "=== 2. with tools"
part batch txn100:4000:1 txn100:12000:1 single:496:1 single:1504:8
part batch8 txn100:8000:8 txn100:24000:8 single:496:1 single:1504:8
part filter filterw:6:1 filterw:15:1 stmt20:10000:1 searchw:1:1
part filter8 filterw:6:8 filterw:15:8 stmt20:10000:1 searchw:1:1
part single1 single:800:1 single:4000:1 single:16:1
part single8 single:2000:8 single:10000:8 single:16:1
sudo chown -R $(id -u) "$O"
