#!/usr/bin/env bash
set -euo pipefail
BUDGET_FILE="crates/reddb-client/SIZE_BUDGET"
BIN_NAME="red_client"
if [[ ! -f "$BUDGET_FILE" ]]; then
  echo "error: size budget file missing at $BUDGET_FILE" >&2
  exit 1
fi
budget=$(grep -m1 -E '^[0-9]+$' "$BUDGET_FILE" || true)
if [[ -z "$budget" ]]; then
  echo "error: $BUDGET_FILE must contain a single integer (bytes)" >&2
  exit 1
fi
cargo build --locked --release --bin "$BIN_NAME" -p reddb-io-client --no-default-features
target_dir="${CARGO_TARGET_DIR:-target}"
src="$target_dir/release/$BIN_NAME"
if [[ ! -f "$src" ]]; then
  echo "error: built binary not found at $src" >&2
  exit 1
fi
stripped=$(mktemp)
trap 'rm -f "$stripped"' EXIT
cp "$src" "$stripped"
strip -s "$stripped"
size=$(stat -c%s "$stripped" 2>/dev/null || stat -f%z "$stripped")
printf 'red_client stripped size: %s bytes\n' "$size"
printf 'red_client size budget:   %s bytes\n' "$budget"
if (( size > budget )); then
  echo "::error::red_client stripped size $size exceeds budget $budget" >&2
  echo "Most likely cause: an engine module (storage / runtime / replication / MCP / AI / server) was pulled into the client crate's dependency tree." >&2
  echo "If the growth is intentional, raise the budget in $BUDGET_FILE in the same PR." >&2
  exit 1
fi
echo "OK — red_client size within budget."
