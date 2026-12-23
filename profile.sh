# profile.sh RED OUT    GitHub machine, 4 CPUs. Documents in batches of 100: rate and CPU with 1, 2 and 4 CPUs, waits for the disk, CPU by function, allocations by caller.
set -u
RED=$1; O=$2; H=$(dirname "$(readlink -f "$0")"); mkdir -p $O; cd $O
start() { D=/var/tmp/d; sudo rm -rf $D; mkdir -p $D; taskset -c $1 $RED server --no-auth --http --path $D/a.rdb --http-bind 127.0.0.1:15900 --wire-bind 127.0.0.1:15950 > server-$2.log 2>&1 & PID=$!
  for i in $(seq 100); do curl -sf http://127.0.0.1:15900/health > /dev/null && return; sleep 0.2; done; tail server-$2.log; exit 1; }
stop() { kill $PID; wait $PID; }
go() { taskset -c $1 python3 $H/docs.py $PID 15950 15900 "${@:2}"; }
lscpu | grep -E "Model name|^CPU\(s\)"
for turn in 1 2; do for kind in docs rows; do for cl in 1 8; do for cpus in 0 0,1 0-3; do c=${cpus/0-3/2,3}; [ $cpus = 0 ] && c=1-3; [ $cpus = 0,1 ] && c=2,3; [ $cpus = 0-3 ] && c=0-3
  start $cpus plain; go $c $cl $kind 24500 "warm cpus=$cpus" > /dev/null; go $c $cl $kind 40000 "cpus=$cpus turn=$turn"; stop; done; done; done; done
cat > sys.bt <<'B'
tracepoint:syscalls:sys_enter_fdatasync,tracepoint:syscalls:sys_enter_fsync,tracepoint:syscalls:sys_enter_sync_file_range /pid == $1/ { @s[tid] = nsecs; }
tracepoint:syscalls:sys_exit_fdatasync,tracepoint:syscalls:sys_exit_fsync,tracepoint:syscalls:sys_exit_sync_file_range /@s[tid]/ { @sync_us[comm] = sum((nsecs - @s[tid]) / 1000); @sync_n[comm] = count(); delete(@s[tid]); }
tracepoint:syscalls:sys_enter_pwrite64,tracepoint:syscalls:sys_enter_write,tracepoint:syscalls:sys_enter_pwritev,tracepoint:syscalls:sys_enter_writev /pid == $1/ { @w[tid] = nsecs; }
tracepoint:syscalls:sys_exit_pwrite64,tracepoint:syscalls:sys_exit_write,tracepoint:syscalls:sys_exit_pwritev,tracepoint:syscalls:sys_exit_writev /@w[tid]/ { @write_us[comm] = sum((nsecs - @w[tid]) / 1000); @write_n[comm] = count(); delete(@w[tid]); }
tracepoint:syscalls:sys_enter_futex /pid == $1/ { @f[tid] = nsecs; }
tracepoint:syscalls:sys_exit_futex /@f[tid]/ { @futex_us[comm, ustack(12)] = sum((nsecs - @f[tid]) / 1000); @futex_n[comm] = count(); delete(@f[tid]); }
END { clear(@s); clear(@w); clear(@f); }
B
for cl in 1 8; do echo "=== waits, $cl clients, 2 CPUs"; start 0,1 waits-$cl; go 2,3 $cl docs 24500 warm > /dev/null
  sudo -E bpftrace -o waits-$cl.txt sys.bt $PID > waits-$cl.err 2>&1 & sleep 10; go 2,3 $cl docs 40000 "waits clients=$cl"; sudo pkill -INT -x bpftrace; sleep 12; grep -aE '^@(sync|write|futex_n)' waits-$cl.txt; stop; done
for cl in 1 8; do echo "=== CPU, $cl clients, 2 CPUs"; start 0,1 cpu-$cl; go 2,3 $cl docs 24500 warm > /dev/null
  sudo perf record -q -e cpu-clock -F 1999 --call-graph fp -p $PID -o p.perf -- sleep 600 2>>perf.err & sleep 2; go 2,3 $cl docs 60000 "cpu clients=$cl"; sudo pkill -INT -x perf; sleep 4
  sudo perf script -f -i p.perf -F comm,tid,time,period,ip,sym 2>>perf.err | gzip > docs-$cl.stacks.gz; sudo rm -f p.perf; stop; done
for m in mi_malloc mi_zalloc mi_malloc_aligned mi_zalloc_aligned; do echo "uprobe:$RED:$m { @n[comm] = count(); @b[comm] = sum(arg0); @who[ustack(24)] = count(); @whob[ustack(24)] = sum(arg0); }"; done > alloc.bt
for m in mi_realloc mi_realloc_aligned; do echo "uprobe:$RED:$m { @rn[comm] = count(); @rb[comm] = sum(arg1); @rwho[ustack(24)] = count(); @rwhob[ustack(24)] = sum(arg1); }"; done >> alloc.bt
export BPFTRACE_MAX_MAP_KEYS=60000 BPFTRACE_CACHE_USER_SYMBOLS=1
echo "=== allocations"; start 0-3 alloc; go 0-3 1 docs 2000 warm > /dev/null; sudo -E bpftrace -o alloc.txt alloc.bt $PID > alloc.err 2>&1 & sleep 12; go 0-3 1 docs 10000 alloc; sudo pkill -INT -x bpftrace; sleep 30; sudo pkill -KILL -x bpftrace; grep -aE '^@r?[nb]\[' alloc.txt; stop
sudo chown -R $(id -u) $O
