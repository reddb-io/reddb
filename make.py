import sys
fix, base = sys.argv[1:]
setup = '''    runs-on: ubuntu-24.04
    timeout-minutes: 350
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7
        with:
          fetch-depth: 0
          persist-credentials: false
      - uses: dtolnay/rust-toolchain@839ed2261f110eedd370cb037b6038e074512c4e # 1.91.0
        with:
          components: clippy, rustfmt
      - uses: ./.github/actions/install-protoc
        with:
          version: '28.3'
      - uses: rui314/setup-mold@da13e0b42e392e3a45d1215033a2270b849d7d36 # v1
      - name: Space
        run: sudo rm -rf /usr/local/lib/android /usr/share/dotnet /opt/ghc
'''
keep = "grep -E '^(CASE|CHECKPOINT|SAVED|BEFORE|RESULT|TREE|WRITTEN|CPU|VERIFIED|test result|thread|assert)'"
out = f'''name: CI

on:
  workflow_dispatch:

permissions:
  contents: read

env:
  CARGO_TERM_COLOR: never
  CARGO_BUILD_JOBS: 4
  CARGO_INCREMENTAL: 0
  RUST_MIN_STACK: 8388608

jobs:
  tests:
    name: Tests
{setup}      - name: Format
        run: cargo fmt --all --check
      - name: The new tests
        run: cargo test --locked -p reddb-io-server --lib -- --nocapture --test-threads 2 a_delta_takes_fewer_rows updates_of_a_table_with_many_indexes long_index_keys
      - name: Checkpoints and maintenance
        if: always()
        run: cargo test --locked -p reddb-io-server --lib -- --test-threads 4 checkpoint mvcc_maintenance memory_admission storage::unified::store
      - name: Clippy
        if: always()
        run: cargo clippy --locked --all -- -D warnings
  before:
    name: The new tests on ${{{{ matrix.version }}}}
    strategy:
      fail-fast: false
      matrix:
        version: [v1.62.24, {base}]
{setup}      - name: They have to fail
        run: |
          set -uo pipefail
          git worktree add --detach "$RUNNER_TEMP/old" ${{{{ matrix.version }}}}
          python3 .github/profile/only_the_tests.py "$RUNNER_TEMP/old"
          cd "$RUNNER_TEMP/old"
          cargo test --locked -p reddb-io-server --lib --no-run || exit 1
          for name in updates_of_a_table_with_many_indexes long_index_keys; do
            cargo test --locked -p reddb-io-server --lib -- --nocapture "$name" && echo "PASSED $name" || echo "FAILED $name"
          done
  speed:
    name: Four more indexes, before and after
{setup}      - name: Build
        env:
          RUSTFLAGS: -C link-arg=-fuse-ld=mold
        run: |
          set -euo pipefail
          lscpu | grep 'Model name'
          for side in "before {base}" "after {fix}"; do
            read -r name commit <<< "$side"
            git worktree add --detach "$RUNNER_TEMP/$name" "$commit"
            python3 .github/profile/patch.py "$RUNNER_TEMP/$name" same
            cd "$RUNNER_TEMP/$name"
            export CARGO_TARGET_DIR="$RUNNER_TEMP/target-$name"
            cargo test --locked --release -p reddb-io-server --lib --no-run --message-format=json > "$RUNNER_TEMP/$name.json" || {{
              jq -r 'select(.reason=="compiler-message" and .message.level=="error") | .message.rendered' "$RUNNER_TEMP/$name.json"
              exit 1
            }}
            exe=$(jq -r 'select(.reason=="compiler-artifact" and .profile.test) | .executable // empty' "$RUNNER_TEMP/$name.json" | tail -1)
            cp "$exe" "$RUNNER_TEMP/$name.bin"
            rm -rf "${{CARGO_TARGET_DIR:?}}"
            cd "$GITHUB_WORKSPACE"
          done
      - name: In turns on one machine
        env:
          PROFILE_TABLES: 1
          PROFILE_LOAD: plain
          PROFILE_ROWS: 1000000
          PROFILE_INDEXES: 1
          PROFILE_PHASE: run
          PROFILE_SECONDS: 300
          PROFILE_CHECKPOINTS: 60
        run: |
          set -uo pipefail
          failed=0
          for turn in "1 before" "2 after" "3 after" "4 before"; do
            read -r n name <<< "$turn"
            echo "=== turn=$n version=$name"
            export PROFILE_DIR="/dev/shm/turn-$n"; mkdir "$PROFILE_DIR"
            timeout 1500 "$RUNNER_TEMP/$name.bin" --ignored --exact runtime::checkpoint_profile_test::checkpoint_profile --nocapture 2>&1 | {keep} || failed=1
            rm -rf "${{PROFILE_DIR:?}}"
          done
          exit $failed
'''
open('.github/workflows/ci.yml','w',encoding='utf-8',newline='\n').write(out)
import yaml; print(list(yaml.safe_load(out)['jobs']))
