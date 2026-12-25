#!/usr/bin/env bash
# build2.sh COMMIT NAME: the server of a commit, with the reasons of its saves in the log.
set -euo pipefail
git checkout -q "$1" -- crates Cargo.lock Cargo.toml
git clean -qfd crates
python3 .github/rights/why.py
cargo build --locked --profile release-fast --bin red > build.txt 2>&1 || { grep -E -A20 "^error" build.txt | head -150; exit 1; }
cp target/release-fast/red "$2"
