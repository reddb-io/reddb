# pair.sh TURNS    red-old against red-new in the order A B B A: documents and table rows in batches of 100, server on 2 CPUs, clients on the other two.
set -u; H=$PWD; lscpu | grep -E "Model name"
one() { D=/tmp/d; rm -rf $D; mkdir -p $D; rm -f next-*; taskset -c 0,1 ./red-$1 server --no-auth --http --path $D/a.rdb --http-bind 127.0.0.1:15900 --wire-bind 127.0.0.1:15950 > server.log 2>&1 & PID=$!
  for i in $(seq 100); do curl -sf http://127.0.0.1:15900/health > /dev/null && break; sleep 0.2; done
  taskset -c 2,3 python3 docs.py $PID 15950 15900 $2 $3 24500 warm > /dev/null; taskset -c 2,3 python3 docs.py $PID 15950 15900 $2 $3 60000 $1 | cut -c1-260; kill $PID; wait $PID; }
for t in $(seq $1); do for kind in docs rows; do for cl in 1 8; do for n in old new new old; do one $n $cl $kind; done; done; done; done
