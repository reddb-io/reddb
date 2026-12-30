.PHONY: help build build-fast release warm test test-fast test-full test-nextest test-nextest-lib test-nextest-e2e test-persistent test-persistent-grimms test-chaos test-chaos-drills test-chaos-replication test-chaos-all test-storage-apocalypse test-dst-storage test-dst-sweep drill-nightly clean clean-package run run-grpc install fmt lint check check-helm check-driver-rust check-driver-python timings cold-start-bench binary-size image-size artifact-size link unlink dev which patch minor major release-push package-check docs publish publish-dry-run env-up env-down env-logs test-env test-env-shell test-env-rust perf-bench

# Paths
LOCAL_BIN := $(HOME)/.local/bin
LOCAL_BINARY := $(PWD)/target/release/reddb
LOCAL_GRPC_BINARY := $(PWD)/target/release/reddb-grpc

# Default target
help:
	@echo "RedDB - Makefile"
	@echo "  See .github/workflows/README.md for local coverage, fuzzing and benchmarks."
	@echo ""
	@echo "Core:"
	@echo "  make build         - Build debug version"
	@echo "  make build-fast    - Build the red binary with the release-fast profile"
	@echo "  make warm          - Prebuild the common dev artifacts (build + tests/benches check)"
	@echo "  make release       - Build optimized release version"
	@echo "  make test          - Run the fast local test layer"
	@echo "  make test-fast     - Run unit/bin tests plus curated smoke/regression integration targets"
	@echo "  make test-full     - Run Rust tests and the isolated latency checks"
	@echo "  make test-wall-budgets - Run the latency checks alone on an idle host"
	@echo "  make test-nextest  - Run the whole suite under cargo-nextest (per-test timeout)"
	@echo "  make test-nextest-lib - Run the fast lib (unit) lane under cargo-nextest"
	@echo "  make test-nextest-e2e - Run the e2e (integration) lane under cargo-nextest"
	@echo "  make test-persistent - Run the persistent multimodel integration layer"
	@echo "  make test-persistent-grimms - Run the Grimms-scale persistent storage fixture"
	@echo "  make test-chaos    - Run local chaos tests"
	@echo "  make test-chaos-all - Run local chaos, drill, replication harness, and storage fault tests"
	@echo "  make test-chaos-membership - Check rotating partitions, join and drain during writes"
	@echo "  make test-storage-apocalypse - Run page reuse, crash, growth and transaction regressions"
	@echo "  make test-dst-storage - Run seeded storage fault recovery tests"
	@echo "  make test-dst-sweep - Run ignored DST replication seed sweep"
	@echo "  make drill-nightly - Run backup/restore drill tests and append drill history"
	@echo "  make test-env PROFILE=replica - Bring up a dedicated test environment and run shell + Rust external-env tests"
	@echo "  make test-env-shell PROFILE=replica - Bring up a dedicated test environment and run shell checks only"
	@echo "  make test-env-rust PROFILE=replica - Run Rust external-env tests against an already running environment"
	@echo "  make clean         - Clean build artifacts"
	@echo "  make clean-package PACKAGE=reddb-io-server - Remove one package's build artifacts"
	@echo "  make run           - Run HTTP server (ARGS='--path ... --bind ...')"
	@echo "  make run-grpc      - Run gRPC server (ARGS='--path ... --bind ...')"
	@echo ""
	@echo "Quality:"
	@echo "  make fmt           - Format code"
	@echo "  make lint          - Run clippy"
	@echo "  make check         - Quick compile check"
	@echo "  make check-helm    - Lint/render the Helm chart topology matrix"
	@echo "  make check-driver-rust - Compile-check the Rust SDK with gRPC enabled"
	@echo "  make check-driver-python - Compile-check the Python SDK"
	@echo "  make timings       - Generate cargo build timings for the red binary"
	@echo "  make cold-start-bench - Measure cold-start P50/P95/P99 baselines"
	@echo "  make binary-size   - Measure release-static binary size"
	@echo "  make image-size    - Measure Docker image size"
	@echo "  make perf-bench    - Capture an insert_sequential flamegraph (requires relaxed kernel knobs; see docs/legacy/perf/perf-knobs.md)"
	@echo ""
	@echo "Release:"
	@echo "  make patch         - Release bump + verify + commit/tag (patch)"
	@echo "  make minor         - Release bump + verify + commit/tag (minor)"
	@echo "  make major         - Release bump + verify + commit/tag (major)"
	@echo "  make release-push  - Push main + tag to fire the release workflow"
	@echo "  make release-verify VERSION=vX.Y.Z - Verify tag/release/assets are in sync"
	@echo "  make install       - Install binaries from source with cargo"
	@echo "  make publish       - Publish crate to crates.io"
	@echo "  make publish-dry-run - Validate package for crates.io"

# Build debug version
build:
	./scripts/cargo-fast.sh build

build-fast:
	./scripts/cargo-fast.sh build --profile release-fast --bin red

# Build release version (optimized)
release:
	./scripts/cargo-fast.sh build --release

warm:
	./scripts/cargo-fast.sh build
	./scripts/cargo-fast.sh check --tests
	./scripts/cargo-fast.sh check --benches

# Run tests
test:
	$(MAKE) test-fast

test-fast:
	./scripts/test-fast.sh

test-full:
	./scripts/cargo-fast.sh test --locked
	$(MAKE) test-wall-budgets

.PHONY: test-wall-budgets
test-wall-budgets:
	bash scripts/test-wall-budgets.sh

# cargo-nextest lanes (issue #973). nextest enforces per-test process isolation
# and a hard per-test timeout (see .config/nextest.toml) so a hung test is
# killed and reported instead of stalling the run. See docs/legacy/testing/nextest-lanes.md.
test-nextest:
	./scripts/cargo-fast.sh nextest run --workspace --locked
	$(MAKE) test-wall-budgets

# Lib lane: fast in-crate unit tests only.
test-nextest-lib:
	./scripts/cargo-fast.sh nextest run --workspace --locked --lib

# e2e lane: the top-level integration-test binaries. Shard across N runners with
# `scripts/nextest-e2e-shard.sh <index> <total>`.
test-nextest-e2e:
	./scripts/cargo-fast.sh nextest run --workspace --locked -E 'kind(test)'

test-persistent:
	./scripts/cargo-fast.sh test --locked --test grouped_general_multimodel integration_persistent_multimodel -- --ignored

test-persistent-grimms:
	./scripts/cargo-fast.sh test --locked --test grouped_general_multimodel integration_persistent_grimms_scale -- --ignored --nocapture

test-chaos:
	./scripts/cargo-fast.sh test --locked --test grouped_chaos_drill_persistence --no-fail-fast chaos_

test-chaos-drills:
	./scripts/cargo-fast.sh test --locked --test grouped_chaos_drill_persistence --no-fail-fast drill_

test-chaos-replication:
	./scripts/cargo-fast.sh test --locked --test grouped_replication jepsen_black_box_harness_self_test_exercises_replay_artifacts_and_checkers

test-chaos-all:
	./scripts/cargo-fast.sh test --locked --test grouped_chaos_drill_persistence --no-fail-fast
	$(MAKE) test-chaos-replication
	$(MAKE) test-chaos-membership
	$(MAKE) test-dst-storage

.PHONY: test-chaos-membership
test-chaos-membership:
	cargo test --locked -p reddb-io-server --lib chaos_live_set_
	cargo test --locked -p reddb-io-server --test multi_writer_cluster_drill_e2e chaos_live_set_

# Storage regressions are deliberately non-ignored and fail this target on any loss,
# duplicate allocation, growth beyond the warmup plateau, or checkpoint regression.
# One sub-target per suite, so that `make -k` runs every suite and still fails
# when any of them does: a failing line inside one recipe stops the recipe.
STORAGE_APOCALYPSE_SUITES := storage-apocalypse-page-cache storage-apocalypse-portable storage-apocalypse-commit storage-apocalypse-cold-refill-plateau storage-apocalypse-checkpoint-deferral storage-apocalypse-inline storage-apocalypse-engine storage-apocalypse-integration
.PHONY: test-storage-apocalypse $(STORAGE_APOCALYPSE_SUITES)
test-storage-apocalypse: $(STORAGE_APOCALYPSE_SUITES)
storage-apocalypse-page-cache:
	cargo test --locked -p reddb-io-engine --lib storage::page_cache::tests -- --test-threads=1
storage-apocalypse-portable:
	cargo test --locked -p reddb-io-engine --test portable -- --test-threads=1
# Skipped here: experimental_retaining_released_root_is_not_recoverable fails on
# main as well (reddb#3152); it still runs in the unit lane of ci.yml.
storage-apocalypse-commit:
	cargo test --locked -p reddb-io-server --lib storage::unified::store::commit:: -- --test-threads=1 --nocapture --skip cold_delete_refill_and_overflow_resize_plateau_100_cycles --skip experimental_retaining_released_root_is_not_recoverable
# Alone: it overflows its stack and aborts the process (reddb#3147), which
# would keep every other suite of the same binary from running.
storage-apocalypse-cold-refill-plateau:
	cargo test --locked -p reddb-io-server --lib storage::unified::store::commit::storage_apocalypse::cold_delete_refill_and_overflow_resize_plateau_100_cycles -- --exact --test-threads=1
storage-apocalypse-checkpoint-deferral:
	cargo test --locked -p reddb-io-server --lib storage::unified::store::checkpoint_delta::reader_deferral_tests:: -- --test-threads=1
storage-apocalypse-inline:
	cargo test --locked -p reddb-io-server --lib inline_ -- --test-threads=1
storage-apocalypse-engine:
	cargo test --locked -p reddb-io-server --lib storage::engine:: -- --test-threads=1
storage-apocalypse-integration:
	cargo test --locked -p reddb-io-server --test cold_control_events --test offline_compaction --test pager_allocation_recovery --test pager_freelist_flush_recovery --test pager_flush_transaction --test paged_checkpoint_rebuild --test single_file_collection_model_recovery --test btree_delete_stack --test btree_mixed_width_split --test checkpoint_open_transaction --test checkpoint_concurrent_transaction --test checkpoint_gc_provenance --test checkpoint_sparse_update --test vacuum_snapshot_horizon --no-fail-fast -- --test-threads=1

.PHONY: test-memory-regressions
test-memory-regressions:
	cargo test --locked -p reddb-io-engine --test recovery_memory -- --test-threads=1
	cargo test --locked -p reddb-io-server --lib runtime::mutation_memory_tests:: -- --test-threads=1
	cargo test --locked -p reddb-io-server --lib scoped_stats_memory_tests -- --test-threads=1 --nocapture
	cargo test --locked -p reddb-io-server --lib artifact_memory_tests -- --test-threads=1
	cargo test --locked -p reddb-io-server --lib trusted_wire_column_checks_recovered_row_shape_and_keeps_alias -- --test-threads=1

.PHONY: test-recovery-io
.PHONY: test-page-identity
test-page-identity:
	cargo test --locked -p reddb-io-server --lib runtime::page_integrity_faults:: -- --test-threads=1
	cargo test --locked -p reddb-io-server --lib storage::engine:: -- --test-threads=1
	cargo test --locked -p reddb-io-engine --test portable -- --test-threads=1

test-recovery-io:
	cargo test --locked -p reddb-io-server --lib runtime::recovery_io_faults:: -- --test-threads=1
	cargo test --locked -p reddb-io-server --lib overflow_checkpoint_undo_survives -- --test-threads=1

test-dst-storage:
	./scripts/cargo-fast.sh test --locked -p unreliable-libc --test sim_power_cut_recovery --test value_equivalence_recovery --test power_cut_recovery --test tm_commit_path_recovery --test store_fork_lifecycle_recovery --test superblock_manifest_zone_recovery

test-dst-sweep:
	./scripts/cargo-fast.sh test --locked -p reddb-io-server replication::dst::tests::dst_seed_sweep -- --ignored

drill-nightly:
	@./scripts/ci/drill-nightly.sh

# Clean artifacts
clean:
	./scripts/cargo-fast.sh clean

# Preserve the other packages' caches when reclaiming stale build variants.
clean-package:
	@test -n "$(PACKAGE)" || { echo 'Set PACKAGE, e.g. reddb-io-server' >&2; exit 2; }
	./scripts/cargo-fast.sh clean -p "$(PACKAGE)"

# Run debug HTTP server
run:
	./scripts/cargo-fast.sh run -- $(ARGS)

# Run debug gRPC server
run-grpc:
	./scripts/cargo-fast.sh run --bin reddb-grpc -- $(ARGS)

# Format code
fmt:
	cargo fmt

# Clippy
lint:
	./scripts/cargo-fast.sh clippy -- -D warnings

# Quick compile check
check:
	./scripts/cargo-fast.sh check --locked

check-helm:
	@./scripts/ci/verify-helm-chart.sh

check-driver-rust:
	./scripts/cargo-fast.sh check -p reddb-io-client --features grpc

check-driver-python:
	./scripts/cargo-fast.sh check --manifest-path drivers/python/Cargo.toml

timings:
	./scripts/cargo-fast.sh build --profile release-fast --bin red --timings

cold-start-bench:
	@./scripts/bench/cold-start-bench.sh

binary-size:
	@./scripts/release/artifact-size.sh binary

image-size:
	@./scripts/release/artifact-size.sh image

artifact-size:
	@./scripts/release/artifact-size.sh all

# Install from source
install:
	./scripts/cargo-fast.sh install --path .

# Link local release binary
link:
	./scripts/cargo-fast.sh build --release
	@mkdir -p $(LOCAL_BIN)
	@ln -sf "$(LOCAL_BINARY)" "$(LOCAL_BIN)/reddb"
	@ln -sf "$(LOCAL_GRPC_BINARY)" "$(LOCAL_BIN)/reddb-grpc"
	@echo "✓ Linked to $(LOCAL_BIN)/reddb and $(LOCAL_BIN)/reddb-grpc"

# Remove local symlink and use cargo-installed binary
unlink:
	@if [ -L "$(LOCAL_BIN)/reddb" ]; then rm -f "$(LOCAL_BIN)/reddb"; fi
	@if [ -L "$(LOCAL_BIN)/reddb-grpc" ]; then rm -f "$(LOCAL_BIN)/reddb-grpc"; fi
	@echo "✓ Removed local links"

# Show which binary is currently in use
which:
	@command -v reddb || true
	@command -v reddb-grpc || true

# Local development mode (build + link)
dev: link
	@echo "✓ RedDB local dev binaries available"

env-up:
	@docker compose -f tests/compose/$${PROFILE:-replica}.yml up -d --build

env-down:
	@docker compose -f tests/compose/$${PROFILE:-replica}.yml down -v

env-logs:
	@docker compose -f tests/compose/$${PROFILE:-replica}.yml logs -f

test-env:
	@./scripts/test-environment.sh $${PROFILE:-replica} all

test-env-shell:
	@./scripts/test-environment.sh $${PROFILE:-replica} shell

test-env-rust:
	@./scripts/test-environment.sh $${PROFILE:-replica} rust

# Release bump helpers — bump version in Cargo.toml + Cargo.lock,
# commit, tag. Operator runs `make release-push` to fire the
# release.yml workflow (binary builds + GitHub release +
# cargo publish + npm publish).
patch:
	@./scripts/release/release.sh patch

minor:
	@./scripts/release/release.sh minor

major:
	@./scripts/release/release.sh major

# Push the latest tag + commit so the release workflow fires.
# Equivalent to `git push --follow-tags`. Run this immediately
# after `make patch|minor|major` once the working tree is clean.
release-push:
	@git push --follow-tags

# Verify a pushed release: tag ↔ GitHub Release ↔ downloadable assets ↔
# npm are all in sync. Pass --wait to poll release.yml until it finishes.
#   make release-verify VERSION=v1.4.0
#   make release-verify VERSION=v1.4.0 WAIT=--wait
release-verify:
	@./scripts/release/verify-release.sh $(VERSION) $(WAIT)

# Manual cargo publish (engine only). Prefer the GitHub release
# workflow (triggered by tag push) for the canonical path. Use
# this only when the workflow is unavailable.
publish:
	@./scripts/release/publish.sh

publish-dry-run:
	@./scripts/release/publish.sh --dry-run

# Local cargo package dry-run for workspace manifests. Mirrors
# the publish-dry-run CI job — catches missing include paths,
# stale path-only deps, and license mismatches without hitting
# the registry.
package-check:
	@echo "==> cargo package (workspace manifests, offline)"
	@cargo package --workspace --allow-dirty --no-verify --offline

# Capture a CPU flamegraph of `red` while the bench-runner drives
# `insert_sequential`. Implements P5 from
# docs/legacy/perf/insert_sequential-2026-05-05.md. See
# docs/legacy/perf/perf-knobs.md for the host requirements
# (kernel.perf_event_paranoid <= 1, kernel.yama.ptrace_scope = 0)
# and how to relax them.
#
# Bench load comes from a benchmark checkout next to this repository.
# Set RDB_BENCHMARK_DIR to use another folder.
# If the bench finishes before the 30 s perf-record window closes,
# re-run the bench loop in another terminal until perf record exits.
#
# Output: target/perf/insert_sequential.svg (+ perf.data alongside).
PERF_OUT_DIR := target/perf
PERF_RED_BIN := target/release/red
PERF_DB_PATH := /tmp/reddb-perf-bench.rdb
PERF_BIND := 127.0.0.1:5050
PERF_DURATION := 30
RDB_BENCHMARK_DIR ?= ../rdb-benchmark

perf-bench:
	@set -e; \
	if ! command -v perf >/dev/null 2>&1; then \
		echo "ERROR: 'perf' is not installed."; \
		echo "  Install with: sudo apt install linux-tools-common linux-tools-$$(uname -r)"; \
		exit 1; \
	fi; \
	paranoid=$$(cat /proc/sys/kernel/perf_event_paranoid 2>/dev/null || echo 4); \
	if [ "$$paranoid" -gt 1 ]; then \
		echo "ERROR: kernel.perf_event_paranoid is $$paranoid — must be <= 1 for unprivileged perf record."; \
		echo "  Fix (until reboot): sudo sysctl kernel.perf_event_paranoid=1 kernel.yama.ptrace_scope=0"; \
		echo "  See docs/legacy/perf/perf-knobs.md for the security trade-off and a permanent fix."; \
		exit 1; \
	fi; \
	ptrace=$$(cat /proc/sys/kernel/yama/ptrace_scope 2>/dev/null || echo 1); \
	if [ "$$ptrace" -gt 0 ]; then \
		echo "ERROR: kernel.yama.ptrace_scope is $$ptrace — must be 0 to attach perf to a sibling-shell process."; \
		echo "  Fix (until reboot): sudo sysctl kernel.yama.ptrace_scope=0"; \
		echo "  See docs/legacy/perf/perf-knobs.md for the security trade-off."; \
		exit 1; \
	fi; \
	if ! command -v inferno-flamegraph >/dev/null 2>&1; then \
		echo "ERROR: 'inferno-flamegraph' is not installed."; \
		echo "  Install with: cargo install inferno"; \
		exit 1; \
	fi; \
	echo "==> building red with frame pointers"; \
	RUSTFLAGS="-Cforce-frame-pointers=yes" ./scripts/cargo-fast.sh build --release --bin red; \
	mkdir -p $(PERF_OUT_DIR); \
	rm -f $(PERF_DB_PATH); \
	echo "==> starting red on $(PERF_BIND) (db=$(PERF_DB_PATH))"; \
	$(PERF_RED_BIN) server --wire-bind $(PERF_BIND) --path $(PERF_DB_PATH) > $(PERF_OUT_DIR)/red.log 2>&1 & \
	RED_PID=$$!; \
	trap "kill $$RED_PID 2>/dev/null || true; wait $$RED_PID 2>/dev/null || true" EXIT INT TERM; \
	sleep 2; \
	if ! kill -0 $$RED_PID 2>/dev/null; then \
		echo "ERROR: red failed to start; see $(PERF_OUT_DIR)/red.log"; \
		exit 1; \
	fi; \
	echo "==> recording perf for $(PERF_DURATION) s against pid $$RED_PID"; \
	echo "    (drive load from $(RDB_BENCHMARK_DIR) — see comments in Makefile)"; \
	perf record -F 99 -g -p $$RED_PID -o $(PERF_OUT_DIR)/perf.data -- sleep $(PERF_DURATION); \
	echo "==> rendering flamegraph to $(PERF_OUT_DIR)/insert_sequential.svg"; \
	perf script -i $(PERF_OUT_DIR)/perf.data | inferno-flamegraph > $(PERF_OUT_DIR)/insert_sequential.svg; \
	echo "==> stopping red (pid $$RED_PID)"; \
	kill $$RED_PID 2>/dev/null || true; \
	wait $$RED_PID 2>/dev/null || true; \
	trap - EXIT INT TERM; \
	echo "OK: $(PERF_OUT_DIR)/insert_sequential.svg"

include scripts/local-checks.mk
