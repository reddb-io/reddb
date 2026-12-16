#!/usr/bin/env bash
# PLAN.md B2 — release artifact size measurement (non-blocking warning report).

set -euo pipefail

cd "$(dirname "$0")/.."

MODE="${1:-all}"
OUT_DIR=bench
SUMMARY="$OUT_DIR/artifact-sizes.md"
BINARY_LIMIT_MIB="${BINARY_LIMIT_MIB:-30}"
IMAGE_LIMIT_MIB="${IMAGE_LIMIT_MIB:-100}"
mkdir -p "$OUT_DIR"

timestamp() {
  date -u +%Y-%m-%dT%H:%M:%SZ
}

human_bytes() {
  python3 - "$1" <<'PY'
import sys
n = int(sys.argv[1])
for unit in ["B", "KiB", "MiB", "GiB"]:
    if n < 1024 or unit == "GiB":
        print(f"{n:.2f} {unit}" if unit != "B" else f"{n} B")
        break
    n /= 1024
PY
}

cargo_target_dir() {
  cargo metadata --locked --no-deps --format-version 1 \
    | python3 -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])'
}

write_header() {
  {
    echo "# Artifact Sizes"
    echo
    echo "Generated: $(timestamp)"
    echo
    echo "Warning thresholds (non-blocking):"
    echo
    echo "- Static Linux binary: < **${BINARY_LIMIT_MIB} MiB**."
    [[ "$MODE" == binary ]] || echo "- Container image: < **${IMAGE_LIMIT_MIB} MiB**."
    echo
    echo "| artifact | bytes | human | target | verdict |"
    echo "|----------|------:|-------|--------|---------|"
  } > "$SUMMARY"
}

append_row() {
  local artifact=$1
  local bytes=$2
  local target=$3
  local verdict=$4
  echo "| ${artifact} | ${bytes} | $(human_bytes "$bytes") | ${target} | ${verdict} |" >> "$SUMMARY"
}

emit_warning() {
  local message=$1
  echo "[artifact-size] WARNING: ${message}"
  if [[ -n "${GITHUB_ACTIONS:-}" ]]; then
    echo "::warning title=Artifact size warning::${message}"
  fi
}

measure_binary() {
  local bin="${1:-}"
  if [[ -z "$bin" ]]; then
    echo "[artifact-size] building release-static red binary"
    cargo build --locked --profile release-static --bin red >/dev/null
    bin="$(cargo_target_dir)/release-static/red"
    if [[ ! -f "$bin" ]]; then
      bin="$bin.exe"
    fi
  fi
  [[ -f "$bin" ]] || { echo "missing release-static binary"; exit 1; }
  local bytes
  bytes=$(wc -c < "$bin" | tr -d ' ')
  local limit=$((BINARY_LIMIT_MIB * 1024 * 1024))
  local verdict="PASS"
  if (( bytes >= limit )); then
    verdict="WARN"
    emit_warning "static red binary is $(human_bytes "$bytes") (${bytes} bytes), above ${BINARY_LIMIT_MIB} MiB target"
  fi
  append_row "$(basename "$bin")" "$bytes" "< ${BINARY_LIMIT_MIB} MiB" "$verdict"
  echo "[artifact-size] binary bytes=$bytes verdict=$verdict"
}

measure_image() {
  command -v docker >/dev/null 2>&1 || {
    echo "[artifact-size] docker not found; cannot measure image"
    exit 1
  }
  local image="${REDDB_SIZE_IMAGE:-reddb:size-check}"
  echo "[artifact-size] building Docker image ${image}"
  docker build -t "$image" . >/dev/null
  local bytes
  bytes=$(docker image inspect "$image" --format '{{.Size}}')
  local limit=$((IMAGE_LIMIT_MIB * 1024 * 1024))
  local verdict="PASS"
  if (( bytes >= limit )); then
    verdict="WARN"
    emit_warning "container image ${image} is $(human_bytes "$bytes") (${bytes} bytes), above ${IMAGE_LIMIT_MIB} MiB target"
  fi
  append_row "container image ${image}" "$bytes" "< ${IMAGE_LIMIT_MIB} MiB" "$verdict"
  echo "[artifact-size] image bytes=$bytes verdict=$verdict"
  docker run --rm "$image" version
}

write_header
case "$MODE" in
  binary)
    measure_binary "${2:-}"
    ;;
  image)
    measure_image
    ;;
  all)
    measure_binary
    measure_image
    ;;
  *)
    echo "usage: $0 [binary [path]|image|all]" >&2
    exit 2
    ;;
esac

if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
  cat "$SUMMARY" >> "$GITHUB_STEP_SUMMARY"
fi

echo "[artifact-size] wrote $SUMMARY"
