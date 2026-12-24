# once.sh OUTDIR NAME=RED...   On a GitHub machine: writes of every kind (once.py), the versions in turn. summary.py OUTDIR A B prints the table.
set -u
O=$1; shift; H=$(dirname "$(readlink -f "$0")"); mkdir -p "$O"; cd "$O" || exit 1; pairs=("$@")
start() { D=$(mktemp -d /var/tmp/vec.XXXXXX); taskset -c 0,1 $RED server --role standalone --no-auth --http --path $D/a.rdb --http-bind 127.0.0.1:15900 --wire-bind 127.0.0.1:15950 --http-max-handlers 64 --http-execution-workers 16 > server-$1.log 2>&1 & PID=$!
  for i in $(seq 100); do curl -sf http://127.0.0.1:15900/health > /dev/null && return; sleep 0.2; done; tail server-$1.log; exit 1; }
stop() { kill "$PID"; wait "$PID"; [[ "$D" = /var/tmp/vec.?????? ]] && rm -rf -- "$D"; }
load() { set -o pipefail; python3 $H/once.py $PID 15950 $O/$1.jsonl "${@:2}" | sed "s/^/$1 /"; }
echo "== $(uname -r) $(nproc) CPUs, $(grep -m1 'model name' /proc/cpuinfo)"; for x in "${pairs[@]}"; do ${x#*=} version; done
export VEC=${VEC:-suite}
for round in $(seq ${ROUNDS:-10}); do order=("${pairs[@]}"); [ $((round % 2)) = 0 ] && order=($(printf '%s\n' "${pairs[@]}" | tac))
  for x in "${order[@]}"; do n=${x%%=*}; RED=${x#*=}; start $n-$round; load $n-$round ${PHASES:-tab100:20000:1 upd100:8000:1 upd100:16000:8 tab100:80000:1 tab100:160000:8 vec100:6000:1 vec100:16000:8 doc100:20000:1 doc100:40000:8 node100:40000:1 node100:80000:8 kv1:3000:1 kv1:12000:8 tab1:3000:1 tab1:12000:8 doc1:3000:1 doc1:12000:8 node1:3000:1 node1:12000:8 upd100:1600:1 upd100:3200:8} > $n-$round.txt 2>&1 || { tail -5 $n-$round.txt; exit 1; }; [ -z "${SIZE:-}" ] || { curl -sf -m 300 -XPOST http://127.0.0.1:15900/checkpoint > /dev/null; echo "SIZE $n-$round $(du -sm $D | cut -f1) MB, peak memory $(grep VmHWM /proc/$PID/status | tr -s "	 " " ")" | tee -a $O/size.txt; }; stop; done; done
for x in "${pairs[@]:1}"; do echo "=== ${pairs[0]%%=*} against ${x%%=*}"; python3 $H/summary.py $O ${pairs[0]%%=*} ${x%%=*}; done
