#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
target="${CARGO_TARGET_DIR:-$PWD/target}"
packages="$target/from-packages"
rm -rf "$target/package" "$packages"
mkdir -p "$packages"
cargo package --workspace --locked --no-verify \
  --exclude reddb-io-ffi --exclude reddb-io-wasm --exclude unreliable-libc
for package in "$target"/package/*.crate; do
  tar -xzf "$package" -C "$packages"
done
members='' paths=''
for manifest in "$packages"/*/Cargo.toml; do
  folder=$(basename "$(dirname "$manifest")")
  name=$(grep -m 1 '^name = ' "$manifest" | cut -d '"' -f 2)
  members+="'$folder', "
  paths+="$name = { path = '$folder' }"$'\n'
done
cat > "$packages/Cargo.toml" <<EOF
[workspace]
resolver = "2"
members = [$members]

[patch.crates-io]
$paths
EOF
cat "$packages/Cargo.toml"
cp Cargo.lock "$packages/"
cargo check --workspace --manifest-path "$packages/Cargo.toml"
cargo check -p reddb-io-client --bin red_client --no-default-features \
  --manifest-path "$packages/Cargo.toml"
