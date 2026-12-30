#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
OUT_DIR=docs/legacy/release
HISTORY="$OUT_DIR/drill-history.md"
mkdir -p "$OUT_DIR"
if [[ ! -f "$HISTORY" ]]; then
  {
    echo "# Backup/Restore Drill History"
    echo
    echo "| timestamp UTC | command | result |"
    echo "|---------------|---------|--------|"
  } > "$HISTORY"
fi
CMD="cargo test --locked --test grouped_chaos_drill_persistence --no-fail-fast drill_"
START="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
LOG="$(mktemp -t drill-nightly.XXXXXX.log)"
set +e
# shellcheck disable=SC2086
eval "$CMD" >"$LOG" 2>&1
STATUS=$?
set -e
if [[ $STATUS -eq 0 ]]; then
  RESULT="PASS"
else
  RESULT="FAIL(exit=${STATUS})"
fi
printf '| %s | `%s` | %s |\n' "$START" "$CMD" "$RESULT" >> "$HISTORY"
cat "$LOG"
rm -f "$LOG"
exit "$STATUS"
