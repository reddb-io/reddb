#!/usr/bin/env bash
set -euo pipefail
RELEASE_REPOSITORY="${GITHUB_REPOSITORY:?GITHUB_REPOSITORY must identify the release repository}"
: "${GH_TOKEN:?GH_TOKEN must hold the workflow token}"
VERSION="$(node -e 'process.stdout.write(require("./package.json").version)')"
if [[ -z "$VERSION" ]]; then
  echo "changesets-tag-release: package.json has no version" >&2
  exit 1
fi
if [[ ! "$VERSION" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[A-Za-z0-9._-]+)?$ ]]; then
  echo "changesets-tag-release: version '$VERSION' is not a valid semver" >&2
  exit 1
fi
TAG="v$VERSION"
RELEASE_REMOTE_REFS="$(git ls-remote --tags origin "refs/tags/$TAG" "refs/tags/$TAG^{}")"
if [[ -n "$RELEASE_REMOTE_REFS" ]]; then
  echo "changesets-tag-release: tag $TAG already on origin — skipping push"
else
  if ! git rev-parse -q --verify "refs/tags/$TAG" >/dev/null; then
    VERSION_COMMIT="$(git log -1 --format=%H -S"\"version\": \"$VERSION\"" -- package.json)"
    if [[ ! "$VERSION_COMMIT" =~ ^[0-9a-f]{40}$ ]]; then
      echo "changesets-tag-release: no commit sets the version $VERSION" >&2
      exit 1
    fi
    git tag -a "$TAG" -m "Release $TAG" "$VERSION_COMMIT"
  fi
  TAG_PUSH_AUTH="$(printf 'x-access-token:%s' "$GH_TOKEN" | base64 | tr -d '[:space:]')"
  GIT_CONFIG_COUNT=1 \
    GIT_CONFIG_KEY_0=http.https://github.com/.extraheader \
    GIT_CONFIG_VALUE_0="AUTHORIZATION: basic $TAG_PUSH_AUTH" \
    git push origin "refs/tags/$TAG"
  RELEASE_REMOTE_REFS="$(git ls-remote --tags origin "refs/tags/$TAG" "refs/tags/$TAG^{}")"
fi
RELEASE_COMMIT="$(printf '%s\n' "$RELEASE_REMOTE_REFS" | awk -v tag="$TAG" '
  $2 == "refs/tags/" tag { direct = $1 }
  $2 == "refs/tags/" tag "^{}" { peeled = $1 }
  END { print peeled != "" ? peeled : direct }
')"
if [[ ! "$RELEASE_COMMIT" =~ ^[0-9a-f]{40}$ ]]; then
  echo "changesets-tag-release: cannot resolve remote commit for $TAG" >&2
  exit 1
fi
RELEASE_EXISTING_RUNS="$(gh run list --repo "$RELEASE_REPOSITORY" --workflow release.yml \
  --branch "$TAG" --limit 100 --json databaseId,headSha \
  --jq ".[] | select(.headSha == \"$RELEASE_COMMIT\") | .databaseId")"
if [[ -n "$RELEASE_EXISTING_RUNS" ]]; then
  echo "changesets-tag-release: publisher already exists for $TAG ($RELEASE_COMMIT)"
  exit 0
fi
gh workflow run release.yml --repo "$RELEASE_REPOSITORY" --ref "$TAG" \
  -f channel=stable -f version="$VERSION" -f publish_cargo=true
echo "changesets-tag-release: dispatched publisher for $TAG ($RELEASE_COMMIT)"
