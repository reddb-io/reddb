#!/usr/bin/env bash
# Publication can succeed before npm serves the new version to every runner.
set -euo pipefail

if (( $# < 2 )); then
  echo "usage: $0 <version> <package> [package ...]" >&2
  exit 2
fi

version="$1"
shift
for attempt in {1..12}; do
  missing=()
  for package in "$@"; do
    spec="$package@$version"
    if ! published="$(npm view "$spec" version --prefer-online --fetch-retries=0 2>/dev/null)" || [[ "$published" != "$version" ]]; then
      missing+=("$spec")
    fi
  done
  if (( ${#missing[@]} == 0 )); then
    exit 0
  fi
  if (( attempt < 12 )); then
    echo "Waiting for npm to serve ${missing[*]}"
    sleep 10
  fi
done

echo "npm did not serve ${missing[*]} after 12 checks" >&2
exit 1
