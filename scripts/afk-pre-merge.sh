#!/usr/bin/env bash
set -eu
set -o pipefail
REPO="${RED_AFK_WORKTREE_PATH:-${RED_AFK_REPO_PATH:-$PWD}}"
if [ ! -d "$REPO" ]; then
    printf 'pre_merge: worktree path %s does not exist\n' "$REPO" >&2
    exit 1
fi
cd "$REPO"
BASE="${RED_AFK_MERGE_BASE:-origin/main}"
HEAD="${RED_AFK_MERGE_HEAD:-HEAD}"
if ! git rev-parse --verify --quiet "$BASE" >/dev/null; then
    printf 'pre_merge: cannot resolve base ref %s\n' "$BASE" >&2
    exit 1
fi
if ! git rev-parse --verify --quiet "$HEAD" >/dev/null; then
    printf 'pre_merge: cannot resolve head ref %s\n' "$HEAD" >&2
    exit 1
fi
mapfile -t CHANGED_FILES < <(git diff --name-only "$BASE"..."$HEAD")
NUM_CHANGED=${#CHANGED_FILES[@]}
failed=0
check() {
    local title="$1"
    local detail="$2"
    printf '[FAIL] %s\n%s\n\n' "$title" "$detail" >&2
    failed=1
}
SCOPE_LIMIT=25
if [ "$NUM_CHANGED" -gt "$SCOPE_LIMIT" ]; then
    check "scope-drift" "$NUM_CHANGED files changed (limit: $SCOPE_LIMIT). Break the PR down."
fi
PROTECTED_RE='^(docs/legacy/conformance/|testdata/conformance/|\.red/adr/|scripts/check-contract-authorities\.mjs|scripts/verify-contract-matrix\.mjs|scripts/contract_matrix_contract\.test\.mjs|scripts/verify-deployment-mode-matrix\.mjs|scripts/deployment_mode_matrix_contract\.test\.mjs)'
if [ "$NUM_CHANGED" -gt 0 ]; then
    bad_paths=$(git diff --name-only --diff-filter=M "$BASE"..."$HEAD" \
        | grep -E "$PROTECTED_RE" || true)
    if [ -n "$bad_paths" ]; then
        check "protected-paths" "modified release-locked paths (CODEOWNERS will reject anyway):
$bad_paths"
    fi
fi
WHITELIST="scripts/lint-untyped-serialization-whitelist.txt"
if [ "$NUM_CHANGED" -gt 0 ]; then
    bad_unwraps=""
    while IFS= read -r f; do
        case "$f" in
            *.rs) : ;;
            *) continue ;;
        esac
        while IFS= read -r line; do
            [ -z "$line" ] && continue
            if [ -f "$WHITELIST" ] \
                && grep -qF "$f" "$WHITELIST"; then
                continue
            fi
            bad_unwraps+="  $f: $line"$'\n'
        done < <(git diff -U0 --diff-filter=ACMRT "$BASE"..."$HEAD" -- "$f" \
            | grep -E '^\+.*\.unwrap\(\)' \
            | sed -E 's/^\+//' || true)
    done < <(printf '%s\n' "${CHANGED_FILES[@]}")
    if [ -n "$bad_unwraps" ]; then
        check "new-unwrap" "added .unwrap() in non-allowlisted files (ratchet, ADR 0056):
$bad_unwraps"
    fi
fi
if printf '%s\n' "${CHANGED_FILES[@]}" | grep -qx 'Cargo.toml'; then
    bad_deps=$(git diff -U0 "$BASE"..."$HEAD" -- Cargo.toml \
        | awk '
            /^\+/ && !/^\+\+\+/ {
                line = substr($0, 2)
                if (line ~ /^[a-zA-Z0-9_-]+[[:space:]]*=/) {
                    if (line !~ /#[[:space:]]*track:/) {
                        printf("  %s\n", line)
                    }
                }
            }
        ' || true)
    if [ -n "$bad_deps" ]; then
        check "new-dep-no-track" "new dependency entries in Cargo.toml without '# track: issue-XXXX':
$bad_deps"
    fi
fi
if [ "$failed" -ne 0 ]; then
    printf '\npre_merge: BLOCKED. Route issue to ready-for-human.\n' >&2
    exit 1
fi
printf 'pre_merge: OK (%s files, base=%s head=%s)\n' \
    "$NUM_CHANGED" "$BASE" "$HEAD" >&2
exit 0
