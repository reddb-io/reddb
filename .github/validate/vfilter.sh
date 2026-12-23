# vfilter.sh OUTDIR ROUNDS NAME=RED...   Search with a filter that keeps 1, 10 and 90% of 10000 vectors: speed in turn, right answers, then where the CPU time goes. CPU 0 and 1 for the server.
set -u
O=$1; ROUNDS=$2; shift 2; H=$(dirname "$(readlink -f "$0")"); mkdir -p "$O"; cd "$O" || exit 1; export VEC=suite
start() { D=$(mktemp -d /var/tmp/vec.XXXXXX); taskset -c 0,1 $RED server --role standalone --no-auth --http --path $D/a.rdb --http-bind 127.0.0.1:15900 --wire-bind 127.0.0.1:15950 > server-$1.log 2>&1 & PID=$!
  for i in $(seq 100); do curl -sf http://127.0.0.1:15900/health > /dev/null && return; sleep 0.2; done; tail server-$1.log; exit 1; }
stop() { kill $PID; wait $PID; rm -rf "${D:?}"; }
load() { python3 $H/vload.py $PID 15950 15900 $O/$1.jsonl "${@:2}" | sed "s/^/$1 /"; }
echo "== $(uname -r) $(nproc) CPUs, $(grep -m1 'model name' /proc/cpuinfo)"; pairs=("$@"); for x in "${pairs[@]}"; do ${x#*=} version; done
for round in $(seq $ROUNDS); do order=("${pairs[@]}"); [ $((round % 2)) = 0 ] && order=($(printf '%s
' "${pairs[@]}" | tac))
  for x in "${order[@]}"; do n=${x%%=*}; RED=${x#*=}; start $n-$round; load $n-$round stmt20:10000:1
    [ $round = 1 ] && python3 $H/vsame.py 15950 10000 $n.answers
    for k in searchw filterw keep1w keep10w keep90w bothw; do load $n-$round $k:4:1; done; load $n-$round filterw:4:8 keep10w:4:8; stop; done; done
f=(*.answers); for a in "${f[@]:1}"; do cmp "${f[0]}" "$a" && echo "same answers: ${f[0]} $a"; done
for x in "${pairs[@]}"; do n=${x%%=*}; RED=${x#*=}; start cpu-$n; load cpu-$n stmt20:10000:1
  for k in searchw filterw keep1w keep90w; do sudo perf record -q -e cpu-clock -F 1999 --call-graph fp -p $PID -o $n.perf -- sleep 600 2>/dev/null & sleep 1; load cpu-$n $k:15:1; sudo pkill -INT -x perf; sleep 3; sudo chown $(id -u) $n.perf
    sudo perf script -i $n.perf -F comm,tid,time,period,ip,sym 2>/dev/null | gzip > $n-$k.stacks.gz; rm -f $n.perf; done; stop; done
