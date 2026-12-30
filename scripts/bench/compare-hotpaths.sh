#!/usr/bin/env bash
set -euo pipefail
if [[ $# -lt 1 || $# -gt 2 || ( $# == 2 && $2 != --strict-timing ) ]]; then
  echo "usage: bash scripts/bench/compare-hotpaths.sh <base-ref> [--strict-timing]" >&2
  exit 2
fi
commit=$(git rev-parse --verify --end-of-options "$1^{commit}")
shift
echo "Base $commit, candidate $(git rev-parse HEAD)"
base=$(mktemp -d)
export CARGO_TARGET_DIR="$PWD/target"
trap 'rm -rf -- "$base"' EXIT
git archive "$commit" | tar -x -C "$base"
bench=crates/reddb-server/benches/audit_hotpaths_bench.rs
cp "$bench" "$base/$bench"
build() {
  CARGO_TARGET_DIR="$PWD/target" cargo bench --locked --no-run -p reddb-io-server \
    --bench audit_hotpaths_bench --message-format=json-render-diagnostics |
    jq -esr 'map(select(.target.name=="audit_hotpaths_bench" and .executable != null))
      | if length == 1 then .[0].executable else error("expected one benchmark") end'
}
before=$(cd "$base" && build)
after=$(build)
status=0
python3 scripts/bench/compare_hotpaths.py "$before" "$after" --output target/pairs.json \
  --write-controls target/writes.json "$@" || status=1
python3 scripts/bench/perf_gate.py "$@" || status=1
# Older comparison revisions keep the gate directly under scripts/.
base_gate=scripts/bench/perf_gate.py
if [[ ! -f "$base/$base_gate" ]]; then base_gate=scripts/perf_gate.py; fi
(cd "$base" && CARGO_TARGET_DIR="$PWD/target" python3 "$base_gate" "$@") || status=1
exit "$status"
