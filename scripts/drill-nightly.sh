#!/usr/bin/env bash
# PLAN.md B3 — nightly backup/restore drill runner.

set -euo pipefail

cd "$(dirname "$0")/.."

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
# Keep the runner log out of the `reddb-*` temp namespace: the drills
# intentionally clean that namespace while checking for leaked DB files.
LOG="$(mktemp -t drill-nightly.XXXXXX.log)"

# Run the drill in the current shell so that PATH (sccache, mold, rustup
# shims) and RUSTC_WRAPPER stay consistent with the runner environment.
# Using `bash -lc` here re-sources /etc/profile and silently drops the
# tool-cache PATH entries the workflow added, leaving RUSTC_WRAPPER=sccache
# pointing at a binary that can't be resolved. See drill-nightly run
# 25418720610 (issue #116) for the failure mode this avoids.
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
