#!/usr/bin/env bash
# One open issue for each kind of automatic run that is red. The next green run
# closes it.
#
# usage: report-red.sh <title> <red|green>
set -euo pipefail

export TITLE="$1"
repo="${GITHUB_REPOSITORY:?}"
run="${GITHUB_SERVER_URL:?}/$repo/actions/runs/${GITHUB_RUN_ID:?}"
issue="$(gh issue list --repo "$repo" --state open --search "in:title \"$TITLE\"" \
  --json number,title --jq '[.[] | select(.title == env.TITLE)][0].number // empty')"
if [[ "$2" == green ]]; then
  [[ -z "$issue" ]] || gh issue close "$issue" --repo "$repo" --comment "Green again: $run"
  exit 0
fi
failed="$(gh api --paginate "repos/$repo/actions/runs/$GITHUB_RUN_ID/jobs?per_page=100" \
  --jq '.jobs[] | select(.conclusion == "failure" or .conclusion == "timed_out" or .conclusion == "cancelled") | "- [\(.name)](\(.html_url))"')"
body="$run at ${GITHUB_SHA:?}

${failed:-The run says which step failed.}"
if [[ -n "$issue" ]]; then
  gh issue comment "$issue" --repo "$repo" --body "$body"
else
  gh issue create --repo "$repo" --title "$TITLE" --label needs-triage --body "$body"
fi
