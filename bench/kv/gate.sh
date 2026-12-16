#!/usr/bin/env bash
# Run three samples against fresh RedDB files and an isolated Redis instance.
set -euo pipefail

if curl -s --max-time 2 http://127.0.0.1:5000/health/ready >/dev/null; then
  echo "Free port 5000 before running the KV benchmark" >&2
  exit 1
fi
out=$(mktemp -d target/kv-bench.XXXXXX)
echo "KV benchmark results: $out"
redis=$(docker run --rm -d -p 127.0.0.1::6379 redis:7.4)
server_pid=""
cleanup() {
  if [[ -n "$server_pid" ]]; then
    kill "$server_pid" 2>/dev/null || true
    wait "$server_pid" 2>/dev/null || true
    server_pid=""
  fi
}
trap 'cleanup; docker stop "$redis" >/dev/null' EXIT
port=$(docker port "$redis" 6379/tcp)
export REDIS_HOST=127.0.0.1 REDIS_PORT="${port##*:}"
export REDDB_URL=http://127.0.0.1:5000 KV_BENCH_OPS=1000 KV_BENCH_WATCH_EVENTS=1000

for sample in 1 2 3; do
  log="$out/$sample.log"
  target/release-fast/red server --path "$out/$sample.rdb" --http-bind 127.0.0.1:5000 > "$log" 2>&1 &
  server_pid=$!
  for attempt in {1..60}; do
    if ! kill -0 "$server_pid" 2>/dev/null; then cat "$log"; exit 1; fi
    if curl -fs "$REDDB_URL/health/ready" >/dev/null; then break; fi
    if [[ "$attempt" == 60 ]]; then cat "$log"; exit 1; fi
    sleep 1
  done
  REDIS_DATABASE="$sample" python3 bench/kv/run.py "$out/$sample.json"
  cleanup
done

python3 bench/kv/aggregate.py "$out/latest.json" "$out"/{1,2,3}.json
python3 bench/kv/check-regression.py bench/results/kv-release-baseline.json "$out/latest.json"
