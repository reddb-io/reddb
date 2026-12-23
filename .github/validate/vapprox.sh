# vapprox.sh (from vrandom.sh; MODE APPROXIMATE, no deletes) OUTDIR NAME=RED...   On a GitHub machine: searches among independent random vectors (the hard case), the versions in turn; then a short profile of the last one. summary.py OUTDIR A B prints the table.
set -u
O=$1; shift; H=$(dirname "$(readlink -f "$0")"); mkdir -p "$O"; cd "$O" || exit 1; pairs=("$@")
start() { D=$(mktemp -d /var/tmp/vec.XXXXXX); taskset -c 0,1 $RED server --role standalone --no-auth --http --path $D/a.rdb --http-bind 127.0.0.1:15900 --wire-bind 127.0.0.1:15950 --http-max-handlers 64 --http-execution-workers 16 > server-$1.log 2>&1 & PID=$!
  for i in $(seq 100); do curl -sf http://127.0.0.1:15900/health > /dev/null && return; sleep 0.2; done; tail server-$1.log; exit 1; }
stop() { kill $PID; wait $PID; rm -rf /var/tmp/vec.*; }
load() { python3 $H/vload.py $PID 15950 15900 $O/$1.jsonl "${@:2}" | sed "s/^/$1 /"; }
echo "== $(uname -r) $(nproc) CPUs, $(grep -m1 'model name' /proc/cpuinfo)"; for x in "${pairs[@]}"; do ${x#*=} version; done
export VEC=random
for round in $(seq ${ROUNDS:-10}); do order=("${pairs[@]}"); [ $((round % 2)) = 0 ] && order=($(printf '%s\n' "${pairs[@]}" | tac))
  for x in "${order[@]}"; do n=${x%%=*}; RED=${x#*=}; start $n-$round; load $n-$round stmt20:10000:4 approxw:5:8 afilterw:5:8 approxw:5:1 afilterw:5:1 exactw:4:8 > /dev/null; stop; done; done
for x in "${pairs[@]:1}"; do echo "=== ${pairs[0]%%=*} against ${x%%=*}"; python3 $H/summary.py $O ${pairs[0]%%=*} ${x%%=*}; done
[ -n "${NOPERF:-}" ] && exit 0
x=${pairs[-1]}; n=prof; RED=${x#*=}
for VEC in suite random; do export VEC; start $n-$VEC; load $n-$VEC stmt20:10000:4 searchw:2:8
  for p in searchw:8:1 filterw:8:1 filterw:8:8 searchh:8:8 searchh:8:1; do f=$VEC-${p//:/-}
    sudo perf record -q -e cpu-clock -F 499 --call-graph fp -p $PID -o $f.perf -- sleep 60 2>>perf.err & sleep 1; load $n-$VEC $p; sudo pkill -INT -x perf; sleep 2; sudo chown $(id -u) $f.perf
    timeout 240 sudo perf script -f -i $f.perf -F comm,tid,time,period,ip,sym 2>>perf.err | gzip > $f.stacks.gz; rm -f $f.perf; done; stop; done
sudo chown -R $(id -u) "$O"
