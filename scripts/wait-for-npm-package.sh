#!/usr/bin/env bash
# Publication can succeed before npm's CDN serves the new version to every runner.
# Default budget: 36 checks x 10s (~6 min), overriding via WAIT_NPM_MAX_ATTEMPTS
# and WAIT_NPM_SLEEP_SECS for fast automated testing.
set -euo pipefail

if (( $# < 2 )); then
  echo "usage: $0 <version> <package> [package ...]" >&2
  exit 2
fi

version="$1"
shift

max_attempts="${WAIT_NPM_MAX_ATTEMPTS:-36}"
sleep_secs="${WAIT_NPM_SLEEP_SECS:-10}"

if ! [[ "$max_attempts" =~ ^[1-9][0-9]*$ ]]; then
  echo "WAIT_NPM_MAX_ATTEMPTS must be a positive integer, got: $max_attempts" >&2
  exit 2
fi
if ! [[ "$sleep_secs" =~ ^[0-9]+$ ]]; then
  echo "WAIT_NPM_SLEEP_SECS must be a non-negative integer, got: $sleep_secs" >&2
  exit 2
fi

cache_root="$(mktemp -d)"
trap 'rm -rf "$cache_root"' EXIT

for (( attempt = 1; attempt <= max_attempts; attempt++ )); do
  missing=()
  # Use a fresh per-attempt npm cache directory so a cached negative/stale
  # packument response from an earlier attempt never masks CDN propagation.
  attempt_cache="$cache_root/attempt-$attempt"
  mkdir -p "$attempt_cache"
  for package in "$@"; do
    spec="$package@$version"
    if ! published="$(npm view "$spec" version --prefer-online --fetch-retries=0 --cache "$attempt_cache" 2>/dev/null)" || [[ "$published" != "$version" ]]; then
      missing+=("$spec")
    fi
  done
  rm -rf "$attempt_cache"
  if (( ${#missing[@]} == 0 )); then
    exit 0
  fi
  if (( attempt < max_attempts )); then
    echo "Waiting for npm to serve ${missing[*]} (attempt ${attempt}/${max_attempts})"
    if (( sleep_secs > 0 )); then
      sleep "$sleep_secs"
    fi
  fi
done

echo "npm did not serve ${missing[*]} after ${max_attempts} checks" >&2
exit 1
