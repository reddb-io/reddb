# vprof.sh OUTDIR PHASE NAME=RED...   On a GitHub machine: where the CPU time of one kind of search goes, the versions in turn (ROUNDS, default 4). vdiff.py OUTDIR PHASE A B prints the difference in microseconds per search.
set -u
O=$1; P=$2; shift 2; H=$(dirname "$(readlink -f "$0")"); mkdir -p "$O"; cd "$O" || exit 1; pairs=("$@"); export VEC=${VEC:-suite}; f=${P//:/-}
start() { D=$(mktemp -d /var/tmp/vec.XXXXXX); taskset -c 0,1 $RED server --role standalone --no-auth --http --path $D/a.rdb --http-bind 127.0.0.1:15900 --wire-bind 127.0.0.1:15950 --http-max-handlers 64 --http-execution-workers 16 > server-$1.log 2>&1 & PID=$!
  for i in $(seq 100); do curl -sf http://127.0.0.1:15900/health > /dev/null && return; sleep 0.2; done; tail server-$1.log; exit 1; }
load() { python3 $H/vload.py $PID 15950 15900 "${@:1}" > /dev/null; }
for round in $(seq ${ROUNDS:-4}); do order=("${pairs[@]}"); [ $((round % 2)) = 0 ] && order=($(printf '%s\n' "${pairs[@]}" | tac))
  for x in "${order[@]}"; do n=${x%%=*}; RED=${x#*=}; start $n-$round; rm -f $O/warm*; load $O/warm.jsonl stmt20:10000:4 ${P%%:*}:2:1 || exit 1; for w in $n-$round perf-$n-$round; do cp $O/warm.jsonl.next $O/$w.jsonl.next; done; load $O/$n-$round.jsonl $P || exit 1
    sudo perf record -q -e cpu-clock -F 499 --call-graph fp -p $PID -o t.perf -- sleep 60 2>>perf.err & sleep 1; load $O/perf-$n-$round.jsonl $P; sudo pkill -INT -x perf; sleep 2; sudo chown $(id -u) t.perf
    timeout 240 sudo perf script -f -i t.perf -F comm,tid,time,period,ip,sym 2>>perf.err | gzip > $f.$n-$round.stacks.gz; sudo rm -f t.perf; kill $PID; wait $PID; rm -rf /var/tmp/vec.*; done; done
