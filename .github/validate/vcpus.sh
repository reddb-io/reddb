# vcpus.sh OUTDIR NAME=RED...   How the vector lines grow with 1, 2, 4 and 8 CPUs, the programs in turn. For 10.101.2.52: no sudo, nothing installed, loopback only.
# Server: CPU 4 and up (8 equal cores). Clients: CPUs 0-3, 12, 13. Data only in $DATA, about 200 MB at a time; every start needs 42 GB of free disk.
set -u
O=$(readlink -m "$1"); shift; H=$(dirname "$(readlink -f "$0")"); DATA=${DATA:-/var/tmp/reddb-build/researcher1/vcpus}; pairs=("$@")
export VEC=suite STATES=1 CLIENT_CPUS=${CLIENT_CPUS:-0,1,2,3,12,13}; FIRST=${FIRST:-4}
case $DATA in /var/tmp/reddb-build/researcher1/*) ;; *) echo "wrong folder: $DATA"; exit 1;; esac
[ -e "$DATA" ] && { echo "$DATA exists already: look at it first"; exit 1; }
mkdir -p "$O" "$DATA"; cd "$O" || exit 1; PID=
end() { [ -n "$PID" ] && kill $PID 2>/dev/null; wait; rm -rf "$DATA"; }; trap end EXIT; trap 'exit 1' INT TERM
curl -s -o /dev/null http://127.0.0.1:15900/health && { echo "port 15900 is in use"; exit 1; }
start() { local free; free=$(df --output=avail -BG "$DATA" | tail -1 | tr -dc 0-9); [ "$free" -ge 42 ] || { echo "STOP: only $free GB free"; exit 1; }
  D=$DATA/$1; mkdir "$D"; taskset -c $FIRST-$((FIRST + $2 - 1)) $RED server --role standalone --no-auth --http --path $D/a.rdb --http-bind 127.0.0.1:15900 --wire-bind 127.0.0.1:15950 --http-max-handlers 64 --http-execution-workers 16 > server-$1.log 2>&1 & PID=$!
  for i in $(seq 100); do curl -sf http://127.0.0.1:15900/health > /dev/null && return; kill -0 $PID 2>/dev/null || break; sleep 0.2; done; echo "STOP: the server does not start"; tail server-$1.log; exit 1; }
stop() { kill $PID; wait $PID; PID=; rm -rf "$D"; }
{ uname -r; nproc; grep -m1 'model name' /proc/cpuinfo; uptime; df -BG "$DATA" | tail -1; for x in "${pairs[@]}"; do sha256sum ${x#*=}; ${x#*=} version; done; } | tee machine.txt
for r in $(seq ${ROUNDS:-3}); do order=("${pairs[@]}"); [ $((r % 2)) = 0 ] && order=($(printf '%s\n' "${pairs[@]}" | tac))
  for c in ${CPUS:-1 2 4 8}; do for x in "${order[@]}"; do n=${x%%=*}_cpus$c; RED=${x#*=}; start $n-$r $c
    python3 $H/vload.py $PID 15950 15900 $O/$n-$r.jsonl single:496:1 single:2000:8 txn100:8000:1 txn100:16000:8 firstw:0:1 searchw:4:1 searchw:4:8 filterw:4:1 filterw:4:8 > $n-$r.out 2>&1 || { echo "FAILED $n-$r"; tail -3 $n-$r.out; }
    stop; echo "$(date +%T) $n-$r $(wc -l < $O/$n-$r.jsonl) of 9 lines, load $(cut -d' ' -f1 /proc/loadavg)"; done; done; done
python3 $H/vcpus_table.py $O | tee table.txt
