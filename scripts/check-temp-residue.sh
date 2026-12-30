#!/usr/bin/env bash
set -euo pipefail
tmpdir="${TMPDIR:-/tmp}"
entries=()
while IFS= read -r -d '' entry; do
    entries+=("$entry")
done < <(find "$tmpdir" -mindepth 1 -maxdepth 1 \
    \( -name 'reddb-*' -o -name 'reddb_*' -o -name '*.rdb' -o -name '*.wal' \) \
    -print0 2>/dev/null || true)
if [[ ${#entries[@]} -eq 0 ]]; then
    echo "OK — no reddb temp residue in $tmpdir."
    exit 0
fi
for entry in "${entries[@]}"; do
    echo "LEAK: $entry"
    rm -rf -- "$entry" 2>/dev/null || true
done
count=${#entries[@]}
printf '\n'
printf '::warning::Test suite left %d temp residue path(s) in %s; cleaned wholesale (non-fatal).\n' "$count" "$tmpdir" >&2
printf 'Each LEAK line above is a test that did not clean up. Long-term fix:\n' >&2
printf 'use temp_data_dir()/temp_db_file()/PersistentDbPath from tests/support/mod.rs\n' >&2
printf 'so cleanup happens on drop (including on panic). This is advisory, not a gate.\n' >&2
exit 0
