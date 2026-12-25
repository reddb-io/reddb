#!/usr/bin/env bash
# Merges the version PR once its checks are green, then tags and releases it.
# Used by .github/workflows/changesets.yml while automatic releases are on.
#
# usage: release-next-version.sh <number of the version PR>
#
# The current folder is the checkout that `changesets/action` leaves behind:
# HEAD is the commit it pushed to the branch of the version PR.
#
# Pushes made with the workflow token start no other workflow, only a dispatch
# does. So this script starts the release itself, and the checks of the version
# PR too: without the secret RELEASE_PAT its branch is pushed with that token.
set -euo pipefail

pr="${1:?the number of the version PR}"
repo="${GITHUB_REPOSITORY:?}"
wait_seconds="${RELEASE_WAIT_SECONDS:-30}"
branch=changeset-release/main

say() { echo "release-next-version: $*"; }

version_in() { node -e 'process.stdout.write(JSON.parse(require("fs").readFileSync(0, "utf8")).version)'; }

git fetch -q origin main
base="$(git rev-parse FETCH_HEAD)"
head="$(git rev-parse HEAD)"
before="$(git show "$base:package.json" | version_in)"
after="$(version_in < package.json)"
if [[ "${before%%.*}" != "${after%%.*}" ]]; then
  say "$before -> $after is a new major version: a person merges #$pr"
  exit 0
fi

# One release at a time. The last job of a release starts this again, and what
# was merged meanwhile is in the version PR by then.
runs="$(gh run list --repo "$repo" --workflow release.yml --limit 50 --json databaseId,headBranch,status \
  --jq '.[] | select(.status != "completed" and (.headBranch | test("^v[0-9]"))) | .databaseId')"
for run in $runs; do
  last="$(gh api "repos/$repo/actions/runs/$run/jobs?per_page=100" \
    --jq '.jobs[] | select(.name == "Start the next version") | .status')"
  if [[ -z "$last" || "$last" == queued ]]; then
    say "release run $run is not finished, it starts this again at its end"
    exit 0
  fi
done

gh workflow run quick-checks.yml --repo "$repo" --ref "$branch"
checks=""
for _ in $(seq 20); do
  checks="$(gh run list --repo "$repo" --workflow quick-checks.yml --commit "$head" \
    --event workflow_dispatch --limit 1 --json databaseId --jq '.[].databaseId')"
  [[ -z "$checks" ]] || break
  sleep "$wait_seconds"
done
[[ -n "$checks" ]] || { say "the checks of $head did not start" >&2; exit 1; }
say "waiting for the checks of $after: https://github.com/$repo/actions/runs/$checks"
while true; do
  state="$(gh run view "$checks" --repo "$repo" --json status,conclusion --jq '.status + " " + .conclusion')"
  [[ "$state" != completed* ]] || break
  sleep "$wait_seconds"
done
[[ "$state" == "completed success" ]] || { say "the checks of $after ended with: $state" >&2; exit 1; }

# A merge commit keeps the commit that was checked, and the tag names that one.
# Changes that reach main in these minutes are not in it. They have their own
# changesets, so they are in the next version. GitHub can need a moment until it
# counts the finished checks, so a refused merge is tried again.
merged=""
for _ in $(seq 20); do
  if GH_TOKEN="${MERGE_TOKEN:-${GH_TOKEN:-}}" gh pr merge "$pr" --repo "$repo" --merge --match-head-commit "$head"; then
    merged=yes
    break
  fi
  git fetch -q origin main
  if [[ "$(git rev-parse FETCH_HEAD)" != "$base" ]]; then
    say "main has moved and #$pr no longer fits, the run for the new commit repeats this"
    exit 0
  fi
  sleep "$wait_seconds"
done
[[ -n "$merged" ]] || { say "GitHub refuses to merge #$pr" >&2; exit 1; }
git fetch -q origin main
git checkout -q --detach FETCH_HEAD
exec bash scripts/changesets-tag-release.sh
