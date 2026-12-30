#!/usr/bin/env bash
set -euo pipefail
TAG="${1:-}"
if [[ -z "$TAG" ]]; then
  echo "usage: $0 <release-tag>" >&2
  exit 2
fi
REPO="${GITHUB_REPOSITORY:-reddb-io/reddb}"
BINS=(red red_client)
SUFFIXES=()
[[ "${ENABLE_LINUX_X64:-true}" != false ]] && SUFFIXES+=(linux-x86_64 linux-x86_64-static)
[[ "${ENABLE_LINUX_ARM64:-true}" != false ]] && SUFFIXES+=(linux-aarch64 linux-aarch64-static)
[[ "${ENABLE_WINDOWS_X64:-true}" != false ]] && SUFFIXES+=(windows-x86_64.exe)
[[ "${ENABLE_MACOS_ARM64:-false}" == true ]] && SUFFIXES+=(macos-aarch64)
NATIVE_SUFFIXES=()
[[ "${ENABLE_LINUX_X64:-true}" != false ]] && NATIVE_SUFFIXES+=(linux-x86_64)
[[ "${ENABLE_LINUX_ARM64:-true}" != false ]] && NATIVE_SUFFIXES+=(linux-aarch64)
[[ "${ENABLE_WINDOWS_X64:-true}" != false ]] && NATIVE_SUFFIXES+=(windows-x86_64)
[[ "${ENABLE_MACOS_ARM64:-false}" == true ]] && NATIVE_SUFFIXES+=(macos-aarch64)
EXTRA_ASSETS=(
  checksums.txt
  SHA256SUMS
  "reddb-io-browser-${TAG#v}.tgz"
  "reddb-docs-${TAG#v}.tar.gz"
  "red-${TAG}.spdx.json"
  "red-${TAG}.cyclonedx.json"
)
echo "verify-release-assets: checking ${REPO}@${TAG}"
ASSETS_JSON="$(gh release view "$TAG" --repo "$REPO" --json assets --jq '[.assets[].name]')"
echo "verify-release-assets: release lists $(jq 'length' <<<"$ASSETS_JSON") assets"
MISSING=()
for bin in "${BINS[@]}"; do
  for suffix in "${SUFFIXES[@]}"; do
    name="${bin}-${suffix}"
    if ! jq -e --arg n "$name" 'index($n)' <<<"$ASSETS_JSON" >/dev/null; then
      MISSING+=("$name")
    fi
  done
done
for suffix in "${NATIVE_SUFFIXES[@]}"; do
  for name in "reddb-ffi-${suffix}.tar.gz" "reddb-node-${suffix}.node"; do
    if ! jq -e --arg n "$name" 'index($n)' <<<"$ASSETS_JSON" >/dev/null; then
      MISSING+=("$name")
    fi
  done
done
for name in "${EXTRA_ASSETS[@]}"; do
  if ! jq -e --arg n "$name" 'index($n)' <<<"$ASSETS_JSON" >/dev/null; then
    MISSING+=("$name")
  fi
done
if (( ${#MISSING[@]} > 0 )); then
  {
    echo
    echo "ERROR: release ${TAG} is missing ${#MISSING[@]} required asset(s):"
    for m in "${MISSING[@]}"; do echo "  - $m"; done
    echo
    echo "These assets back the npm platform packages, native embedded drivers, checksum verification, artifact attestations, and curl-based installer."
    echo "Do NOT publish to npm without them — see docs/legacy/release-runbook.md"
    echo "(\"Release asset contract\")."
  } >&2
  exit 1
fi
echo "verify-release-assets: all $((${#BINS[@]} * ${#SUFFIXES[@]} + 2 * ${#NATIVE_SUFFIXES[@]})) required platform assets present."
