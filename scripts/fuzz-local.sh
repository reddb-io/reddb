#!/usr/bin/env bash
set -euo pipefail
TIME="${FUZZ_TIME:-60}"             # seconds per target
MEM_MAX="${FUZZ_MEM_MAX:-10G}"      # cgroup hard cap (box has ~14G; leaves headroom)
RSS_MB="${FUZZ_RSS_MB:-4096}"       # libFuzzer per-process RSS limit
MALLOC_MB="${FUZZ_MALLOC_MB:-2048}" # abort+report on a single huge malloc
ALL=(sql_parser migration_parser conn_string_parser query_with_params)
if [ "$#" -gt 0 ]; then
  TARGETS=("$@")
else
  TARGETS=("${ALL[@]}")
fi
export RUSTUP_TOOLCHAIN="${RUSTUP_TOOLCHAIN:-nightly}"
REAL_CARGO="$(rustup which --toolchain nightly cargo 2>/dev/null || echo cargo)"
for t in "${TARGETS[@]}"; do
  echo ">>> fuzz $t  (${TIME}s, MemoryMax=$MEM_MAX, rss=${RSS_MB}MB, malloc=${MALLOC_MB}MB)"
  cargo fuzz build "$t"    # guard-capped build (nightly via RUSTUP_TOOLCHAIN)
  if command -v systemd-run >/dev/null 2>&1; then
    systemd-run --user --scope -q -p MemoryMax="$MEM_MAX" -p MemorySwapMax=0 -- \
      "$REAL_CARGO" fuzz run "$t" -- \
        -max_total_time="$TIME" -rss_limit_mb="$RSS_MB" -malloc_limit_mb="$MALLOC_MB"
  else
    echo "WARN: systemd-run not available — running with libFuzzer limits only (no cgroup)"
    "$REAL_CARGO" fuzz run "$t" -- \
      -max_total_time="$TIME" -rss_limit_mb="$RSS_MB" -malloc_limit_mb="$MALLOC_MB"
  fi
done
