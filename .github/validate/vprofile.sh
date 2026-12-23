# vprofile.sh OUTDIR NAME=RED...   On a GitHub machine: vector writes and searches, the same data for every version. CPU 0 and 1 for the server, the others for the clients.
set -u
O=$1; shift; H=$(dirname "$(readlink -f "$0")"); mkdir -p "$O"; cd "$O" || exit 1
start() { D=$(mktemp -d /var/tmp/vec.XXXXXX); taskset -c 0,1 $RED server --role standalone --no-auth --http --path $D/a.rdb --http-bind 127.0.0.1:15900 --wire-bind 127.0.0.1:15950 --http-max-handlers 64 --http-execution-workers 16 > server-$1.log 2>&1 & PID=$!
  for i in $(seq 100); do curl -sf http://127.0.0.1:15900/health > /dev/null && return; sleep 0.2; done; tail server-$1.log; exit 1; }
stop() { kill $PID; wait $PID; }
load() { python3 $H/vload.py $PID 15950 15900 $O/$1.jsonl "${@:2}" | sed "s/^/$1 /"; }
rec() { local n=$1; shift; sudo perf record -q -e cpu-clock -F 1999 --call-graph fp -p $PID -o $n.perf -- sleep 600 2>>perf.err & sleep 1; load "$@"; sudo pkill -INT -x perf; sleep 3; sudo chown $(id -u) $n.perf
  sudo perf script -f -i $n.perf -F comm,tid,time,period,ip,sym 2>>perf.err | gzip > $n.stacks.gz; }
echo "== $(uname -r) $(nproc) CPUs, $(grep -m1 'model name' /proc/cpuinfo)"
pairs=("$@")
for x in "${pairs[@]}"; do RED=${x#*=}; $RED version; done
echo "=== 1. without a tool, in turn"
for round in $(seq ${ROUNDS:-8}); do order=("${pairs[@]}"); [ $((round % 2)) = 0 ] && order=($(printf '%s\n' "${pairs[@]}" | tac))
  for x in "${order[@]}"; do n=${x%%=*}; RED=${x#*=}; export VEC=$([ $round -le 4 ] && echo suite || echo random); start $n-$round; load $n-$round single:496:1 single:1504:8 txn100:8000:1 stmt20:4000:1 stmt20:4000:8 searchw:5:1 searchw:8:8 exactw:8:8 filterw:5:1 filterw:8:8 searchh:8:8 exacth:8:8; stop; done; done
export VEC=suite
for x in "${pairs[@]}"; do n=${x%%=*}; RED=${x#*=}
  echo "=== 2. CPU time, $n"; start cpu-$n; load cpu-$n single:496:1 single:1504:8
  rec $n-single cpu-$n single:20000:8; stop; start cpu2-$n; load cpu2-$n single:16:1; rec $n-txn cpu2-$n txn100:10000:1; stop
  start cpu3-$n; load cpu3-$n stmt20:10000:1; for k in searchw searchh; do rec $n-$k cpu3-$n $k:20:8; done; rec $n-filterw cpu3-$n filterw:20:8; stop
  export VEC=random; start cpu4-$n; load cpu4-$n stmt20:10000:1; for k in searchh filterw; do rec $n-random-$k cpu4-$n $k:20:8; done; stop; export VEC=suite
done
cat > sys.bt <<'B'
tracepoint:syscalls:sys_enter_fdatasync,tracepoint:syscalls:sys_enter_fsync,tracepoint:syscalls:sys_enter_pwrite64,tracepoint:syscalls:sys_enter_write,tracepoint:syscalls:sys_enter_futex,tracepoint:syscalls:sys_enter_msync /pid == $1/ { @[probe] = count(); }
B
cat > alloc.bt <<'B'
uprobe:RED:mi_malloc_aligned,uprobe:RED:mi_zalloc_aligned,uprobe:RED:mi_malloc,uprobe:RED:mi_zalloc { @calls[comm] = count(); @bytes[comm] = sum(arg0); @who[ustack(10)] = count(); @whob[ustack(10)] = sum(arg0); }
uprobe:RED:mi_realloc_aligned,uprobe:RED:mi_realloc { @recalls[comm] = count(); @rebytes[comm] = sum(arg1); @rewho[ustack(10)] = count(); }
B
export BPFTRACE_MAX_MAP_KEYS=60000 BPFTRACE_MAP_KEYS_MAX=60000 BPFTRACE_CACHE_USER_SYMBOLS=1
for x in "${pairs[@]}"; do n=${x%%=*}; RED=${x#*=}; sed "s#RED#$RED#g" alloc.bt > alloc-$n.bt
  for part in txn100:2000:1 single:2000:8 searchw:5:8 filterw:5:1; do for tool in sys alloc-$n; do p=${part%%:*}; t=$n-${tool%%-*}-$p
    start t-$t; load t-$t stmt20:10000:1
    sudo -E bpftrace -o $t.txt $tool.bt $PID > $t.err 2>&1 & sleep 10; load t-$t $part; sudo pkill -INT -x bpftrace; sleep 12; sudo pkill -KILL -x bpftrace
    echo "--- $t"; head -3 $t.err; grep -aE '^@(calls|bytes|recalls|rebytes|\[)' $t.txt; stop
  done; done
done
sudo chown -R $(id -u) "$O"
