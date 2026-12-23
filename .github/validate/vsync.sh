# vsync.sh OUTDIR RED   Which code writes to the disk while vectors are inserted in a transaction?
set -u
O=$1; RED=$2; H=$(dirname "$(readlink -f "$0")"); mkdir -p "$O"; cd "$O" || exit 1
export BPFTRACE_MAX_MAP_KEYS=60000 BPFTRACE_MAP_KEYS_MAX=60000 BPFTRACE_CACHE_USER_SYMBOLS=1 VEC=suite
cat > sync.bt <<'B'
tracepoint:syscalls:sys_enter_fdatasync,tracepoint:syscalls:sys_enter_fsync,tracepoint:syscalls:sys_enter_pwrite64,tracepoint:syscalls:sys_enter_pwritev,tracepoint:syscalls:sys_enter_write,tracepoint:syscalls:sys_enter_msync,tracepoint:syscalls:sys_enter_sync_file_range /pid == $1/ { @n[probe] = count(); @s[probe, comm, ustack(24)] = count(); }
B
for part in txn100:2000:1 stmt20:2000:1 single:400:1; do p=${part%%:*}
  D=$(mktemp -d /var/tmp/vec.XXXXXX); $RED server --role standalone --no-auth --http --path $D/a.rdb --http-bind 127.0.0.1:15900 --wire-bind 127.0.0.1:15950 > server-$p.log 2>&1 & PID=$!
  for i in $(seq 100); do curl -sf http://127.0.0.1:15900/health > /dev/null && break; sleep 0.2; done
  python3 $H/vload.py $PID 15950 15900 $O/$p.jsonl single:16:1
  sudo -E bpftrace -o $p.txt sync.bt $PID > $p.err 2>&1 & sleep 10
  python3 $H/vload.py $PID 15950 15900 $O/$p.jsonl $part; sudo pkill -INT -x bpftrace; sleep 12; sudo pkill -KILL -x bpftrace
  echo "--- $part"; grep -aE '^@n' $p.txt; kill $PID; wait $PID
done
sudo chown -R $(id -u) "$O"
