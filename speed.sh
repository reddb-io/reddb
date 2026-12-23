# speed.sh TURNS PROGRAM…   key/value, documents and rows in batches of 100, one after the other with every program; server on CPUs 0 and 1.
set -u; T=$1; shift; H=$PWD; lscpu | grep -E "Model name"
begin() { rm -rf d next-*; mkdir d; REDDB_DURABILITY="async_window(1000)" taskset -c 0,1 ./red-$1 server --role standalone --no-auth --http --path d/a.rdb --workers 2 --http-bind 127.0.0.1:15900 --wire-bind 127.0.0.1:15950 > server.log 2>&1 & P=$!
  for i in $(seq 100); do curl -sf http://127.0.0.1:15900/health > /dev/null && break; sleep 0.2; done; sleep 1; }
end() { kill -9 $P; wait $P 2>/dev/null; sed 's/\x1b\[[0-9;]*m//g' server.log | grep "delta checkpoint completed" | tail -1 | grep -o "off_lock_prepared=[0-9]*\|off_lock_consumed=[0-9]*\|off_lock_aborted=[0-9]*" | tr '\n' ' '; echo; }
for t in $(seq $T); do L="$*"; [ $((t % 2)) = 0 ] && L=$(echo $L | tr ' ' '\n' | tac | tr '\n' ' ')
  for k in txn plain table; do for n in $L; do begin $n; taskset -c 2,3 python3 kv.py 15950 20 $k > /dev/null; echo "KV $n $k $(taskset -c 2,3 python3 kv.py 15950 1500 $k $P | head -1)"; end; done; done
  for c in 1 8; do for n in $L; do begin $n; taskset -c 2,3 python3 docs.py $P 15950 15900 $c docs 24500 warm > /dev/null; taskset -c 2,3 python3 docs.py $P 15950 15900 $c docs 60000 $n | cut -c1-230; end; done; done
done
