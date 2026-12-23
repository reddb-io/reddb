# profile.sh RED OUTDIR   On a GitHub machine (root): where the server spends CPU time, where its threads wait, and who allocates, during table writes.
set -u
RED=$1; O=$2; H=$(dirname "$(readlink -f "$0")"); mkdir -p $O; cd $O
start() { D=/var/tmp/w$1; sudo rm -rf $D; mkdir -p $D; $RED server --role ${ROLE:-standalone} --no-auth --http --path $D/a.rdb --http-bind 127.0.0.1:15900 --wire-bind 127.0.0.1:15950 --http-max-handlers 64 --http-execution-workers 16 > server-$1.log 2>&1 & PID=$!
  for i in $(seq 100); do curl -sf http://127.0.0.1:15900/health > /dev/null && return; sleep 0.2; done; tail server-$1.log; exit 1; }
holds() { sed 's/\[[0-9;]*m//g' server-$1.log | grep -E 'applied cold delta|held writers|republishes a whole|prepared off-lock|catalog barriers' | cut -c1-520 | tail -${2:-60}; }
stop() { kill $PID; wait $PID; }
load() { python3 $H/load.py $PID 15950 15900 $O/$1.jsonl "${@:2}" | cut -c1-1600; }
fill() { load $1 batch:16000 batch:40000; sleep 3; }          # as in the m14 test: 16,000 rows, then past the first checkpoint
top() { sudo perf report -f -i $1.perf --no-children -g none --percent-limit 0.3 --sort comm,symbol --stdio 2>>perf.err | grep -v '^#' | grep . | cut -c1-200 | head -${2:-110}; }
echo "== $(uname -r) $(nproc) CPUs"; $RED version
echo "=== 1. without a tool"; start plain; load plain docs:12000 docs:60000; fill plain; load plain batch:200000 single:20000 batch:100000 update:40000; stop; holds plain
echo "--- updates with the existing switch for batched index removals"; export REDDB_EXPERIMENTAL_CHECKPOINT_BATCH_POSTING_DELETES=1; start switch; fill switch; load switch batch:60000 update:40000; stop; holds switch; unset REDDB_EXPERIMENTAL_CHECKPOINT_BATCH_POSTING_DELETES
for part in ${PARTS:-docs:80000 update:30000 batch:200000 single:30000}; do n=${part%%:*}
  echo "=== 2. CPU time, $n"; start cpu-$n; fill cpu-$n
  sudo perf record -q -e cpu-clock -F 1999 --call-graph fp -p $PID -o $n.perf -- sleep 600 2>>perf.err & sleep 2; load cpu-$n $part; sudo pkill -INT -x perf; sleep 4
  ls -la $n.perf; echo "--- threads"; sudo perf report -f -i $n.perf --no-children -g none --sort comm --stdio 2>>perf.err | grep -v '^#' | grep . | head -20; echo "--- functions"; top $n
  sudo perf script -f -i $n.perf -F comm,tid,time,period,ip,sym 2>>perf.err | gzip > $n.stacks.gz; rm -f $n.perf; stop
done
cat > offcpu.bt <<'B'
tracepoint:sched:sched_switch { if (args->prev_state != 0 && pid == $1) { @s[args->prev_pid] = nsecs; @u[args->prev_pid] = ustack(14); @c[args->prev_pid] = comm; }
  $t = @s[args->next_pid]; if ($t) { @ms[@c[args->next_pid], @u[args->next_pid]] = sum((nsecs - $t) / 1000); @n[@c[args->next_pid], @u[args->next_pid]] = count(); delete(@s[args->next_pid]); delete(@u[args->next_pid]); delete(@c[args->next_pid]); } }
END { clear(@s); clear(@u); clear(@c); }
B
cat > alloc.bt <<'B'
uprobe:RED:mi_malloc_aligned,uprobe:RED:mi_zalloc_aligned { @calls[comm] = count(); @bytes[comm] = sum(arg0); @who[comm, ustack(9)] = count(); }
uprobe:RED:mi_malloc,uprobe:RED:mi_zalloc { @calls[comm] = count(); @bytes[comm] = sum(arg0); @who[comm, ustack(9)] = count(); }
uprobe:RED:mi_realloc_aligned,uprobe:RED:mi_realloc { @recalls[comm] = count(); @rebytes[comm] = sum(arg1); @rewho[comm, ustack(9)] = count(); }
B
sed -i "s#RED#$RED#g" alloc.bt
export BPFTRACE_MAX_MAP_KEYS=60000 BPFTRACE_CACHE_USER_SYMBOLS=1
for part in ${ALLOC:-docs:40000 batch:100000 single:10000 update:10000}; do n=${part%%:*}
  for tool in alloc; do
    echo "=== 3. $tool, $n"; start $tool-$n; fill $tool-$n
    sudo -E bpftrace -o $tool-$n.txt $tool.bt $PID > $tool-$n.err 2>&1 & sleep 12; load $tool-$n $part; sudo pkill -INT -x bpftrace; sleep 25; sudo pkill -KILL -x bpftrace
    head -5 $tool-$n.err; ls -la $tool-$n.txt; grep -aE '^@(calls|bytes|recalls|rebytes)' $tool-$n.txt; stop
  done
done
sudo chown -R $(id -u) $O
