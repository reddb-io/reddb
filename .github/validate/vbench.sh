# vbench.sh OUTDIR ROUNDS NAME=RED...   Vector writes, searches and the start after a kill, versions in turn on one machine. CPU 0 and 1 for the server.
set -u
O=$1; ROUNDS=$2; shift 2; H=$(dirname "$(readlink -f "$0")"); mkdir -p "$O"; cd "$O" || exit 1; export VEC=suite
DEV=$(basename "$(readlink -f /sys/dev/block/$(stat -c '%Hd:%Ld' /var/tmp))"); [ -e /sys/block/$DEV ] || DEV=$(basename "$(dirname "$(readlink -f /sys/class/block/$DEV)")")
disk() { awk '{print $5, $16}' /sys/block/$DEV/stat; }   # writes, flushes
wait_up() { for i in $(seq 3000); do curl -sf http://127.0.0.1:15900/health > /dev/null && return; sleep 0.01; done; tail server-$1.log; exit 1; }
start() { taskset -c 0,1 $RED server --role standalone --no-auth --http --path $D/a.rdb --http-bind 127.0.0.1:15900 --wire-bind 127.0.0.1:15950 --http-max-handlers 64 --http-execution-workers 16 >> server-$1.log 2>&1 & PID=$!; wait_up $1; }
load() { n=$1; shift; for part in "$@"; do a=($(disk)); python3 $H/vload.py $PID 15950 15900 $O/$n.jsonl $part > $n.last || cat $n.last; b=($(disk)); echo "$n $(cat $n.last) disk_writes=$((b[0]-a[0])) flushes=$((b[1]-a[1]))" | tee -a lines.txt; done; }
echo "== $(uname -r) $(nproc) CPUs, $(grep -m1 'model name' /proc/cpuinfo), disk $DEV"
pairs=("$@"); for x in "${pairs[@]}"; do ${x#*=} version; done
for round in $(seq $ROUNDS); do order=("${pairs[@]}"); [ $((round % 2)) = 0 ] && order=($(printf '%s\n' "${pairs[@]}" | tac))
  for x in "${order[@]}"; do n=${x%%=*}; RED=${x#*=}; D=$(mktemp -d /var/tmp/vec.XXXXXX); start $n-$round
    load $n-$round ${PHASES:-single:500:1 single:2000:8 txn100:10000:1 txn100:10000:4 stmt20:4000:1} ${SEARCH:-}
    kill -KILL $PID; wait $PID 2> /dev/null; t0=$(date +%s%N); start $n-$round; t1=$(date +%s%N)
    python3 $H/vfirst.py 15950 > $n.first; t2=$(date +%s%N); echo "$n-$round start_after_kill_ms=$(((t1-t0)/1000000)) first_search_ms=$(((t2-t1)/1000000)) $(cat $n.first) wal_bytes=$(du -sb $D | cut -f1)" | tee -a lines.txt
    kill $PID; wait $PID; rm -rf "${D:?}"; done; done
