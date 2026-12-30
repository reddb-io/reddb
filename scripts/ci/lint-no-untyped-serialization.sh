#!/usr/bin/env bash
set -u
set -o pipefail
SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
REPO_ROOT=$(cd -- "$SCRIPT_DIR/../.." && pwd)
WHITELIST_FILE="$SCRIPT_DIR/lint-untyped-serialization-whitelist.txt"
if [ ! -f "$WHITELIST_FILE" ]; then
  echo "lint: missing whitelist file: $WHITELIST_FILE" >&2
  exit 2
fi
TARGETS=()
if [ "$#" -eq 0 ]; then
  TARGETS+=("$REPO_ROOT/crates")
else
  for arg in "$@"; do
    TARGETS+=("$arg")
  done
fi
FILE_LIST=$(mktemp)
VIOLATIONS_FILE=$(mktemp)
trap 'rm -f "$FILE_LIST" "$VIOLATIONS_FILE"' EXIT
for target in "${TARGETS[@]}"; do
  if [ -f "$target" ]; then
    printf '%s\n' "$target" >>"$FILE_LIST"
  elif [ -d "$target" ]; then
    find -L "$target" \
      \( -name target -o -name node_modules \) -prune \
      -o \( -type f \( -name '*.rs' -o -name '*.rs.fixture' \) -print \) \
      >>"$FILE_LIST"
  else
    echo "lint: path not found: $target" >&2
    exit 2
  fi
done
is_whitelisted() {
  local file="$1"
  local line_no="$2"
  local body="$3"
  while IFS= read -r raw; do
    local entry="${raw%% #*}"
    entry="${entry%"${entry##*[![:space:]]}"}"
    entry="${entry#"${entry%%[![:space:]]*}"}"
    case "$entry" in
      ''|'#'*) continue ;;
    esac
    local entry_path="${entry%%:*}"
    local entry_pat=""
    case "$entry" in
      *:*) entry_pat="${entry#*:}" ;;
    esac
    case "$file" in
      *"$entry_path") : ;;
      *) continue ;;
    esac
    if [ -z "$entry_pat" ] || [ "$entry_pat" = "*" ]; then
      return 0
    fi
    if printf '%s' "$body" | grep -qE -- "$entry_pat"; then
      return 0
    fi
  done <"$WHITELIST_FILE"
  return 1
}
scan_pattern() {
  local pattern="$1"
  while IFS= read -r f; do
    [ -z "$f" ] && continue
    awk -v file="$f" -v pat="$pattern" '
      /^[[:space:]]*\/\// { next }
      $0 ~ pat { printf "%s\t%d\t%s\n", file, NR, $0 }
    ' "$f"
  done <"$FILE_LIST"
}
emit_violation() {
  local category="$1"
  local file="$2"
  local line_no="$3"
  local body="$4"
  if is_whitelisted "$file" "$line_no" "$body"; then
    return 0
  fi
  printf '%s\t%s\t%s\t%s\n' \
    "$category" "$file" "$line_no" "$body" \
    >>"$VIOLATIONS_FILE"
}
scan_tracing_format() {
  local file="$1"
  awk -v file="$file" '
    BEGIN { depth = 0; start_line = 0 }
    {
      raw = $0
      stripped = $0
      cidx = index(stripped, "//")
      if (cidx > 0) {
        before = substr(stripped, 1, cidx - 1)
        if (before ~ /^[[:space:]]*$/ || before ~ /[[:space:]]$/) {
          stripped = before
        }
      }
    }
    {
      pos = 1
      line_text = stripped
      while (pos <= length(line_text)) {
        rest = substr(line_text, pos)
        if (depth == 0) {
          if (match(rest, /(tracing::)?(info|warn|error|debug|trace)![[:space:]]*[(]/)) {
            depth = 1
            start_line = NR
            opener = substr(rest, RSTART, RLENGTH)
            pos += RSTART + RLENGTH - 1
            continue
          } else {
            break
          }
        }
        ch = substr(line_text, pos, 1)
        if (ch == "(") { depth += 1 }
        else if (ch == ")") {
          depth -= 1
          if (depth == 0) { pos += 1; continue }
        }
        ahead = substr(line_text, pos)
        if (match(ahead, /^format![[:space:]]*[(]/) || match(ahead, /^write![[:space:]]*[(]/)) {
          print NR "\t" raw
        }
        pos += 1
      }
    }
  ' "$file"
}
while IFS= read -r file; do
  scan_tracing_format "$file" | while IFS=$'\t' read -r ln body; do
    emit_violation "tracing+format" "$file" "$ln" "$body"
  done
done <"$FILE_LIST"
while IFS=$'\t' read -r file ln body; do
  [ -z "$file" ] && continue
  case "$file" in
    *header_escape_guard*) continue ;;
  esac
  emit_violation "header+format" "$file" "$ln" "$body"
done < <(scan_pattern '[.]header[[:space:]]*[(][^,]+,[[:space:]]*&?format![[:space:]]*[(]')
while IFS=$'\t' read -r file ln body; do
  [ -z "$file" ] && continue
  emit_violation "audit+format" "$file" "$ln" "$body"
done < <(scan_pattern '(audit|audit_log|auditor)[a-z_]*[.](record|record_event|append|log|log_event|emit)[a-z_]*[[:space:]]*[(][[:space:]]*format![[:space:]]*[(]')
while IFS=$'\t' read -r file ln body; do
  [ -z "$file" ] && continue
  emit_violation "json+format" "$file" "$ln" "$body"
done < <(scan_pattern 'json![[:space:]]*[(][^)]*format![[:space:]]*[(]')
while IFS=$'\t' read -r file ln body; do
  [ -z "$file" ] && continue
  case "$file" in
    *reddb-wire/src/sanitizer.rs) continue ;;
  esac
  emit_violation "tainted-unwrap" "$file" "$ln" "$body"
done < <(scan_pattern '(Tainted::0|[.]expose_secret[[:space:]]*[(][[:space:]]*[)])')
while IFS=$'\t' read -r file ln body; do
  [ -z "$file" ] && continue
  case "$file" in
    *header_escape_guard*) continue ;;
  esac
  emit_violation "header-from-str" "$file" "$ln" "$body"
done < <(scan_pattern '(http::)?HeaderValue::from_str[[:space:]]*[(]')
while IFS=$'\t' read -r file ln body; do
  [ -z "$file" ] && continue
  case "$file" in
    *runtime/query_request.rs) continue ;;
  esac
  emit_violation "transport-codec-import" "$file" "$ln" "$body"
done < <(scan_pattern 'pub([[:space:]]*[(][^)]*[)])?[[:space:]]+fn[[:space:]]+(try_)?json_value_to_schema_value')
while IFS=$'\t' read -r file ln body; do
  [ -z "$file" ] && continue
  emit_violation "transport-codec-import" "$file" "$ln" "$body"
done < <(scan_pattern 'crate::rpc_stdio::((try_)?json_value_to_schema_value|query_result_to_json)')
if [ ! -s "$VIOLATIONS_FILE" ]; then
  echo "lint-no-untyped-serialization: clean ($(wc -l <"$FILE_LIST" | tr -d ' ') files scanned)"
  exit 0
fi
sort -u "$VIOLATIONS_FILE" | awk -F'\t' '
  {
    cat=$1; file=$2; ln=$3; body=$4
    printf("[%s] %s:%s\n    %s\n", cat, file, ln, body)
    counts[cat]++
    total++
  }
  END {
    printf("\n%d violation(s) across %d category/categories.\n", total, length(counts))
    for (c in counts) {
      printf("  %-18s  %d\n", c, counts[c])
    }
    print ""
    print "Each violation must either (a) migrate to the typed guard"
    print "named in ADR 0010 or (b) be added to"
    print "scripts/ci/lint-untyped-serialization-whitelist.txt with a"
    print "comment + tracking issue."
  }
'
exit 1
