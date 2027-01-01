# Optional checks run from the repository root. See .github/workflows/README.md.
.PHONY: check-deps audit coverage-crypto coverage-file coverage-types coverage-wire coverage-rql \
        coverage-parser fuzz-parsers test-grpc test-park test-pgwire test-pgwire-compare \
        test-browser-native test-browser test-browser-example test-client-codecs test-native-recovery \
        check-sql-reference check-tla check-benchmarks bench-columnar bench-kv perf-gate \
        operator-bootstrap runtime-qualification

check-deps:
	cargo check --locked --all
	cargo metadata --locked --manifest-path drivers/python/Cargo.toml --format-version 1 > /dev/null
	cargo test --locked --lib

audit:
	cargo audit --deny warnings
	cargo audit --deny warnings --file drivers/python/Cargo.lock
	cargo audit --deny warnings --file drivers/node/Cargo.lock
	cargo audit --deny warnings --file fuzz/Cargo.lock
	cargo audit --deny warnings --file tests/primitive_compat/Cargo.lock
	cargo audit --deny warnings --file crates/reddb-mcu/firmware/nano-esp32/Cargo.lock

coverage-crypto coverage-types:
	cargo llvm-cov -p reddb-io-$(@:coverage-%=%) --summary-only --fail-under-lines 90

coverage-file:
	cargo llvm-cov -p reddb-io-file --summary-only --ignore-filename-regex 'tests\.rs$$' --fail-under-lines 90

coverage-wire:
	cargo llvm-cov -p reddb-io-wire --summary-only --ignore-filename-regex 'crates/reddb-types/' --fail-under-lines 90

coverage-rql:
	cargo llvm-cov -p reddb-io-rql --lib --summary-only --ignore-filename-regex 'crates/reddb-types/' --fail-under-lines 90

coverage-parser:
	mkdir -p target
	cargo llvm-cov --lib -p reddb-io-server --lcov --output-path target/parser.lcov -- storage::query

FUZZ_SECONDS ?= 2700
fuzz-parsers:
	@test "$(FUZZ_SECONDS)" -gt 0 || { echo "FUZZ_SECONDS must be positive" >&2; exit 1; }
	python3 scripts/ci/seed-parser-fuzz-corpus.py
	for target in sql_parser migration_parser conn_string_parser query_with_params; do \
		cargo +nightly fuzz run "$$target" -- -max_total_time="$(FUZZ_SECONDS)" \
			-rss_limit_mb=4096 -malloc_limit_mb=2048 || exit 1; \
	done

test-grpc:
	bash scripts/release/check-versions.sh
	node --test tests/contracts/release_tooling_contract.test.mjs
	cargo test --locked -p reddb-io-server --test server_wire_http_grpc grpc_compression_smoke::

test-park:
	cargo test --locked --test grouped_sql_core park_migration_
	cargo test --locked --test docs_spatial_guide
	cargo test --locked -p reddb-io-server --test server_storage_wal native_state_recovery::
	cargo test --locked --test grouped_documents_kv_queues test_queue_persistent_reopen_retains_messages_and_pending_ownership
	cargo build --locked --bin red
	REDDB_TEST_BINARY=target/debug/red python3 tests/system/test-park-migration-regressions.py

test-native-recovery:
	cargo test --locked -p reddb-io-server --test server_storage_wal single_file_collection_model_recovery:: -- --test-threads=1
	cargo build --locked --bin red
	out=$$(mktemp -d target/recovery.XXXXXX) && \
	REDDB_TEST_BINARY=target/debug/red$(if $(filter Windows_NT,$(OS)),.exe) \
		python3 tests/system/test-native-kv-crash-recovery.py --output "$$out/report"

test-pgwire:
	cargo build --locked --bin red
	cargo test --locked -p reddb-io-server --lib -- wire::postgres:: pgwire_parity --test-threads=1
	bash tests/pgwire_clients/run.sh
	python3 tests/pgwire_clients/netbird_management.py --postgres-control
	python3 tests/pgwire_clients/netbird_management.py --red target/debug/red

test-pgwire-compare: test-pgwire
	python3 tests/pgwire_clients/client_matrix.py --red target/debug/red --json target/pgwire-matrix.json
	python3 tests/pgwire_clients/sql_vocabulary.py --red target/debug/red --postgres 17.12 --require-all --json target/pgwire-vocabulary.json
	python3 tests/pgwire_clients/netbird_parity.py --red target/debug/red --report target/netbird-parity.json
	cargo check --locked
	cargo test --locked --test grouped_general_multimodel e2e_reserved_system_fields
	cargo test --locked --test grouped_sql_core e2e_table_foreign_keys
	cargo test --locked --test grouped_sql_core e2e_returning
	cargo test --locked -p reddb-io-server --test server_sql_query sql_result_parity::
	cargo test --locked -p reddb-io-server --lib concurrent_btree_backfill_admits_sql_writes_and_survives_reopen

test-browser-native:
	cargo test --locked -p reddb-io-file -p reddb-io-engine
	cargo clippy --locked -p reddb-io-engine --all-targets --no-deps -- -D warnings
	cargo test --locked -p reddb-io-types --test type_authority
	cargo test --locked -p reddb-io-types --lib duration::tests
	cargo metadata --locked --manifest-path drivers/node/Cargo.toml --format-version 1 > /dev/null
	cargo metadata --locked --manifest-path drivers/python/Cargo.toml --format-version 1 > /dev/null
	cargo test --locked -p reddb-io-server --test server_sql_query -- portable_query_engine:: runtime_query_behavior::
	cargo test --locked -p reddb-io-server --test server_storage_wal dead_storage_modules::
	cargo test --locked -p reddb-io-server --test server_auth_vault vault_import_corruption::
	cargo test --locked -p reddb-io-server --lib -- \
	  storage::query::unified \
	  storage::unified::manager \
	  storage::unified::store::shared_state_tests \
	  storage::unified::store::commit::tests \
	  storage::engine::pager \
	  storage::engine::btree \
	  storage::engine::overflow
	cargo test --locked -p reddb-io-server --test server_storage_wal -- pager_allocation_recovery:: pager_freelist_flush_recovery:: pager_flush_transaction:: paged_checkpoint_rebuild:: btree_delete_stack:: btree_mixed_width_split:: issue_704_btree_rebuild_spills_oversized::
	cargo test --locked -p reddb-io-server --lib -- \
	  runtime::transaction_state \
	  runtime::table_row_mvcc_resolver
	cargo test --locked -p reddb-io --test grouped_mvcc_transactions
	cargo test --locked -p reddb-io-server --test server_auth_vault vault_transactions::
	cargo test --locked -p reddb-io-server --test server_storage_wal -- vacuum_snapshot_horizon:: checkpoint_open_transaction:: checkpoint_concurrent_transaction:: checkpoint_gc_provenance:: checkpoint_sparse_update::
	cargo test --locked -p reddb-io-server --lib -- \
	  physical::json_codec \
	  storage::unified::devx::reddb::contract_cache \
	  application::collection_contract_enforcer \
	  application::ttl_payload
	cargo test --locked -p reddb-io --test grouped_sql_core e2e_collection_expressions
	cargo test --locked -p reddb-io-server --lib -- \
	  geo::h3 \
	  runtime::expr_eval \
	  runtime::join_filter \
	  runtime::query_exec::table \
	  storage::query::planner \
	  runtime::evaluator_differential \
	  runtime::query_exec::aggregate \
	  runtime::window_phase \
	  auth::vault::tests::portable_vault_preserves_native_auth_payload_and_passphrase_contract
	cargo test --locked -p reddb-io-server --test server_auth_vault vault_contract::
	cargo check --locked --workspace --all-targets

test-browser:
	cargo clippy --locked -p reddb-io-wasm -p reddb-io-engine --lib --example browser_conformance --example pager_conformance --target wasm32-unknown-unknown --no-deps -- -D warnings
	pnpm --filter @reddb-io/browser build
	pnpm --filter @reddb-io/browser test
	pnpm --filter @reddb-io/browser test:distribution
	cd drivers/dart && dart pub get && \
	  dart format --output=none --set-exit-if-changed lib/reddb_browser.dart lib/src/browser test/browser_runtime_probe.dart && \
	  dart analyze lib/reddb_browser.dart lib/src/browser test/browser_runtime_probe.dart
	pnpm --filter @reddb-io/browser build:interop
	pnpm --filter @reddb-io/browser test:interop

test-browser-example:
	pnpm --filter @reddb-io/browser build
	pnpm --filter @reddb-io/browser-example build
	pnpm --filter @reddb-io/browser-example test

test-client-codecs: export REDDB_BENCH_BASELINE = $(CURDIR)
test-client-codecs: export REDDB_BENCH_ROUNDS = 3
test-client-codecs: export REDDB_BENCH_SAMPLE_MS = 5
test-client-codecs:
	node --test drivers/js-client/test/*.test.mjs
	cargo clippy --locked -p reddb-io-wire --lib --example client_codec --target wasm32-unknown-unknown --no-deps -- -D warnings
	node drivers/js-client/bench/build-wasm.mjs
	REDDB_BENCH_OUTPUT=target/client-codecs.json node drivers/js-client/bench/run.mjs
	REDDB_BENCH_OUTPUT=target/client-frames.json node drivers/js-client/bench/run-frames.mjs

check-sql-reference:
	python3 scripts/docs/check-sql-reference.py

check-tla:
	echo "e20447644bfabd29d6bd0fc2c0eb1473fb301c1a0e4dfe1961938ce5a191edbf  tools/tla2tools.jar" | sha256sum -c -
	cd specs/tla && for spec in ElectionSafety Durability ReplicationSafetyEnvelope SafeReconfig CommitProtocol OwnershipTransition; do \
		java -XX:+UseParallelGC -cp ../../tools/tla2tools.jar tlc2.TLC -deadlock -config "$$spec.cfg" "$$spec.tla" || exit 1; \
	done

check-benchmarks:
	python3 -m unittest discover -s bench/query -p test_read_paths.py -v
	python3 -m unittest discover -s bench/kv -p test_compare.py -v
	python3 bench/check_evidence.py

bench-columnar:
	cargo bench -p reddb-io-server --bench columnar_read_bench projection-vs-row-guard -- --sample-size 10

bench-kv:
	cargo build --profile release-fast --bin red
	bash bench/kv/gate.sh

perf-gate:
	python3 scripts/bench/perf_gate.py

operator-bootstrap:
	cargo check --locked --example operator_import_bootstrap
	cargo test --locked --release --example operator_import_bootstrap
	cargo build --locked --release --example operator_import_bootstrap
	sha256sum target/release/examples/operator_import_bootstrap > target/operator_import_bootstrap.sha256
	git rev-parse HEAD > target/operator_import_bootstrap.source

runtime-qualification:
	mkdir -p target
	cargo +1.95.0 test --locked --release -p reddb-io-server --lib --no-run --message-format=json > target/runtime-qualification.jsonl
	out=$$(mktemp -d target/qualification.XXXXXX) && \
	python3 scripts/bench/prepare-runtime-qualification-artifact.py --cargo-messages target/runtime-qualification.jsonl \
		--destination "$$out/runtime"
