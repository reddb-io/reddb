#!/usr/bin/env bash
# one.sh <binary> <test> <label>: one run, its times, and the stacks if it takes over 10 minutes.
bin=$1; name=$2; label=$3; out=$(mktemp)
begin=$(date +%s.%N)
"$bin" --exact "$name" --nocapture > "$out" 2>&1 &
pid=$!
limit=$(( $(date +%s) + 600 )); hung=
while kill -0 $pid 2>/dev/null; do
  if [ "$(date +%s)" -gt "$limit" ]; then
    hung=yes
    for look in 1 2; do
      echo "== $label: stacks, look $look"
      sudo gdb -p $pid -batch -ex "set pagination off" -ex "thread apply all bt 25" 2>/dev/null | grep -E "^Thread|^#" | cut -c1-230 | head -400
      sleep 10
    done
    kill -9 $pid
  fi
  sleep 0.2
done
wait $pid; code=$?
echo "RUN $label: $(echo "$(date +%s.%N) - $begin" | bc | cut -d. -f1) s, code $code, hung ${hung:-no}"
grep -E "PART|  KIND|ERROR|panicked|test result|lock order" "$out" | sed "s/^/$label | /" | cut -c1-260
rm -f "$out"
