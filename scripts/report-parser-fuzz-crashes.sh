#!/usr/bin/env bash
set -euo pipefail
target="${1:?usage: report-parser-fuzz-crashes.sh <target>}"
artifact_dir="fuzz/artifacts/${target}"
fuzz_rss_limit_mb="${FUZZ_RSS_LIMIT_MB:-4096}"
fuzz_malloc_limit_mb="${FUZZ_MALLOC_LIMIT_MB:-2048}"
if [ ! -d "${artifact_dir}" ] || ! find "${artifact_dir}" -type f | grep -q .; then
  echo "No fuzz artifacts found for ${target}; skipping issue creation."
  exit 0
fi
empty_count=0
non_empty_artifacts=()
while IFS= read -r artifact; do
  if [ -s "${artifact}" ]; then
    non_empty_artifacts+=("${artifact}")
  else
    empty_count=$((empty_count + 1))
    echo "Skipping zero-byte artifact ${artifact} (no input to reproduce)."
  fi
done < <(find "${artifact_dir}" -type f | sort)
if [ "${#non_empty_artifacts[@]}" -eq 0 ]; then
  echo "All ${empty_count} fuzz artifact(s) for ${target} are zero-byte; not filing an issue."
  echo "Empty artifacts are the signature of an out-of-memory failure detected outside the execution of a unit (for example during corpus load), which leaves no reproducer input. Inspect the fuzzer log in the workflow run to diagnose the run."
  exit 0
fi
gh label create "release-blocker" \
  --color "B60205" \
  --description "Blocks release until resolved" >/dev/null 2>&1 || true
header="$(mktemp)"
tmin_log="$(mktemp)"
b64_file="$(mktemp)"
create_body="$(mktemp)"
comment_body="$(mktemp)"
sections_dir="$(mktemp -d)"
title_suffix="crash"
trap 'rm -rf "${header}" "${tmin_log}" "${b64_file}" "${create_body}" "${comment_body}" "${sections_dir}"' EXIT
{
  echo "Nightly parser fuzz found a failure in \`${target}\`."
  echo
  echo "- Workflow run: ${GITHUB_RUN_URL:-unknown}"
  echo "- Target: \`${target}\`"
  echo "- Reproduce locally:"
  echo
  echo '```bash'
  echo "cargo +nightly install cargo-fuzz --locked"
  echo "cargo +nightly fuzz run ${target} fuzz/artifacts/${target}/<artifact> -- -rss_limit_mb=${fuzz_rss_limit_mb} -malloc_limit_mb=${fuzz_malloc_limit_mb}"
  echo '```'
  echo
  echo "## Minimized input"
  echo
} > "${header}"
if [ "${empty_count}" -gt 0 ]; then
  {
    echo "> Note: ${empty_count} zero-byte artifact(s) were skipped (out-of-memory outside a unit, e.g. during corpus load; no reproducer input)."
    echo
  } >> "${header}"
fi
declare -a basenames=()
idx=0
for artifact in "${non_empty_artifacts[@]}"; do
  base="$(basename "${artifact}")"
  minimized="${RUNNER_TEMP:-/tmp}/${target}-${base}.min"
  cp "${artifact}" "${minimized}"
  artifact_kind="crash"
  if [[ "${base}" == oom-* ]]; then
    artifact_kind="out-of-memory"
    title_suffix="out-of-memory"
  fi
  cargo +nightly fuzz tmin "${target}" "${minimized}" -- -max_total_time=60 >"${tmin_log}" 2>&1 || true
  {
    echo "Artifact: \`${artifact}\`"
    echo
    echo "- Failure kind: ${artifact_kind}"
    echo
    echo "- Bytes: $(wc -c < "${minimized}")"
    echo "- Base64:"
    echo
    echo '```text'
    if base64 --wrap=0 "${minimized}" >"${b64_file}" 2>/dev/null; then
      cat "${b64_file}"
    else
      base64 "${minimized}"
    fi
    echo
    echo '```'
    echo
  } > "${sections_dir}/${idx}"
  basenames+=("${base}")
  idx=$((idx + 1))
done
title="release-blocker: parser fuzz ${title_suffix} in ${target}"
issue_number="$(gh issue list --state open --label release-blocker \
  --search "in:title \"parser fuzz ${title_suffix} in ${target}\"" \
  --json number,title \
  --jq "map(select(.title == \"${title}\")) | .[0].number // empty")"
if [ -z "${issue_number}" ]; then
  cat "${header}" > "${create_body}"
  for i in "${!basenames[@]}"; do
    cat "${sections_dir}/${i}" >> "${create_body}"
  done
  gh issue create \
    --title "${title}" \
    --label "release-blocker" \
    --body-file "${create_body}"
  exit 0
fi
existing_content="$(gh issue view "${issue_number}" --json body,comments \
  --jq '.body, (.comments[]?.body)')"
declare -a new_indices=()
for i in "${!basenames[@]}"; do
  if ! grep -qF -- "${basenames[$i]}" <<<"${existing_content}"; then
    new_indices+=("${i}")
  fi
done
if [ "${#new_indices[@]}" -eq 0 ]; then
  echo "Known failure \"${title}\" recurred in ${GITHUB_RUN_URL:-unknown} with no new inputs (#${issue_number}); nothing to report."
  exit 0
fi
{
  echo "Nightly parser fuzz reproduced this failure again."
  echo
  echo "- Workflow run: ${GITHUB_RUN_URL:-unknown}"
  echo
  echo "## New reproducers"
  echo
} > "${comment_body}"
for i in "${new_indices[@]}"; do
  cat "${sections_dir}/${i}" >> "${comment_body}"
done
gh issue comment "${issue_number}" --body-file "${comment_body}"
