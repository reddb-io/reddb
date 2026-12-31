# RedDB tests

Run commands from the repository root. Start with `make test-fast` for workspace unit and binary tests plus selected integration cases. It doesn't start Docker or run every integration test.

| What you're testing | Where to look | How to run it |
| --- | --- | --- |
| Behavior across crates, the CLI or a public API | [Grouped Rust suites](grouped/) | `cargo test --locked --test grouped_auth_iam_security auth_tenant_isolation::` |
| SQL output and window functions | [Regression cases](regress/) and [window cases](conformance/window/) | `cargo test --locked --test grouped_surface_contracts regress::` or `cargo test --locked --test grouped_analytics_metrics conformance_window::` |
| Persistence across restarts | [Multimodel suite](grouped/general_multimodel.rs) | `make test-persistent` includes the ignored persistent cases |
| Shared wire formats and routing | [Cross-driver fixtures](fixtures/conformance/) | `node scripts/ci/check-contract-authorities.mjs` checks the index. Run the affected drivers against the same fixtures. |
| Release, documentation and CI rules | [Node contracts](contracts/) and [tooling tests](tooling/) | `node --test tests/contracts/ci-contract.test.mjs` or `python3 -m unittest discover -s tests/tooling -p test_pr_rules.py` |
| Live servers and clients | [System tests](system/), [Compose profiles](compose/) and [PostgreSQL clients](pgwire_clients/) | `make test-env PROFILE=replica` requires Docker. Individual scripts document their binary or service requirements. |
| Fault injection and compatibility | [Cluster scenarios](cluster-chaos/) and [primitive compatibility](primitive_compat/) | Follow each suite's setup instructions. These run isolated workloads or compare implementations. |

For all workspace integration binaries, use `make test-nextest-e2e` with cargo-nextest installed. See the [test workflow](../.github/workflows/tests.yml) for CI partitions and the [quick checks](../.github/workflows/quick-checks.yml) for tool versions and dependencies.

## Check replication and recovery manually

Use a disposable cluster. The [RedWire scenarios](system/redwire-recovery.mjs) write test keys and deliberately interrupt connections. With `make env-up PROFILE=replica`, wait for both nodes to be ready, then run the cases you need.

```sh
# Check for the marker on the replica for up to 30 seconds. Use 0 for a single read.
node tests/system/redwire-recovery.mjs replication 127.0.0.1 5050 5051 30
# Check rollback and subsequent writes after abandoning an open transaction.
node tests/system/redwire-recovery.mjs transaction 127.0.0.1 5050
# Interrupt writers for 30 seconds while checking a healthy session.
node tests/system/redwire-recovery.mjs disconnect 127.0.0.1 5050 5000 30
```

Run `node tests/system/redwire-recovery.mjs readiness 127.0.0.1 5050 5000` separately only to reproduce a stalled server. It expects readiness to change from HTTP 200 to 503 within a minute of interrupting large writes. A healthy server that keeps serving requests will fail this reproduction. Run `make env-down PROFILE=replica` to remove the test stack and its volumes.

## Add a Rust integration test

The root [Cargo manifest](../Cargo.toml) disables automatic discovery (`autotests = false`). Grouping cases into shared binaries avoids linking the database once for every file.

**Search existing suites first** (`tests/grouped/<domain>/` and `crates/reddb-server/tests/`) so you extend the right domain instead of creating a duplicate suite in a different directory.

1. Pick the matching harness from the table below and inspect its domain directory under `tests/grouped/`.
2. Add your case to the closest module, or place a new file beside it and register it with a relative `#[path = "..."] mod ...;` in that harness file. For example, [auth_iam_security.rs](grouped/auth_iam_security.rs) loads [auth_tenant_isolation.rs](grouped/auth_security/auth_tenant_isolation.rs). Reuse shared helpers instead of writing new ones.
3. Run the matching `--test` target with the module filter and confirm the expected tests ran. Run `node --test tests/contracts/ci-contract.test.mjs` to check registration and `python3 scripts/ci/check_feature_tests.py` for feature coverage.

Reserve a top-level `tests/*.rs` file for a separate `[[test]]` target with its own build requirements, such as [the S3 archive suite](serverless_wal_archive.rs) or the runnable documentation suites (`docs_getting_started_quickstarts.rs`, `docs_spatial_guide.rs`, `llms_txt_generated.rs`).

### Grouped Rust harnesses (`tests/grouped/`)

| Cargo `--test` target | Harness file | Domain subdirectories covered |
| --- | --- | --- |
| `grouped_ai_search` | [grouped/ai_search.rs](grouped/ai_search.rs) | `ai_search`, `ai_local_vector`, `ai_provider_contracts`, vector/semantic search |
| `grouped_analytics_metrics` | [grouped/analytics_metrics.rs](grouped/analytics_metrics.rs) | `sql_window`, `timeseries_metrics`, `conformance/window`, analytical queries |
| `grouped_auth_iam_security` | [grouped/auth_iam_security.rs](grouped/auth_iam_security.rs) | `auth_security`, `tenancy_policy`, RLS, column policies, IAM |
| `grouped_chaos_drill_persistence` | [grouped/chaos_drill_persistence.rs](grouped/chaos_drill_persistence.rs) | `chaos`, `pitr_drills`, `storage_durability`, `runtime_persistence` |
| `grouped_cli_transport` | [grouped/cli_transport.rs](grouped/cli_transport.rs) | `cli_transport`, `redwire_protocol`, CLI subcommands and transports |
| `grouped_documents_kv_queues` | [grouped/documents_kv_queues.rs](grouped/documents_kv_queues.rs) | `docs_kv_queue`, documents, key-value, queues, streams |
| `grouped_general_multimodel` | [grouped/general_multimodel.rs](grouped/general_multimodel.rs) | `multimodel_query`, `vcs`, cross-model & persistent reopen (`make test-persistent`) |
| `grouped_graph_topology` | [grouped/graph_topology.rs](grouped/graph_topology.rs) | `graph_analytics`, graph traversal and topology |
| `grouped_http_grpc_auth` | [grouped/http_grpc_auth.rs](grouped/http_grpc_auth.rs) | `http_grpc_auth`, HTTP/gRPC endpoints and authentication |
| `grouped_materialized_views_events_config_audit` | [grouped/materialized_views_events_config_audit.rs](grouped/materialized_views_events_config_audit.rs) | `audit`, `config_tier`, `control_feedback`, `events_retention`, materialized views |
| `grouped_mvcc_transactions` | [grouped/mvcc_transactions.rs](grouped/mvcc_transactions.rs) | `mvcc_transactions`, isolation levels, savepoints, conflicts |
| `grouped_probabilistic` | [grouped/probabilistic.rs](grouped/probabilistic.rs) | `probabilistic`, sketches (HLL, Bloom, CMS, t-digest) |
| `grouped_replication` | [grouped/replication.rs](grouped/replication.rs) | `replication`, primary-replica WAL and failover |
| `grouped_sql_core` | [grouped/sql_core.rs](grouped/sql_core.rs) | `schema_query_core`, `dml_updates`, `locking_concurrency`, core SQL |
| `grouped_surface_contracts` | [grouped/surface_contracts.rs](grouped/surface_contracts.rs) | `surface_contracts`, `regress/`, SQL output regressions |
| `grouped_timeseries_retention` | [grouped/timeseries_retention.rs](grouped/timeseries_retention.rs) | `timeseries_metrics`, `timeseries_remaining`, `events_retention`, hypertables |

### Grouped server harnesses (`crates/reddb-server/tests/grouped/`)

`crates/reddb-server/Cargo.toml` also sets `autotests = false` and groups server integration suites by domain (`cargo test --locked -p reddb-io-server --test <target> <module>::`):

| Cargo `--test` target | Harness file | Domain covered |
| --- | --- | --- |
| `server_auth_vault` | [grouped/auth_vault.rs](../crates/reddb-server/tests/grouped/auth_vault.rs) | Vault, RLS/row policies, rights, control events, security audits |
| `server_cluster` | [grouped/cluster.rs](../crates/reddb-server/tests/grouped/cluster.rs) | Multi-node cluster E2E, ADR 0089, failover, consensus, serverless runtime |
| `server_parsers` | [grouped/parsers.rs](../crates/reddb-server/tests/grouped/parsers.rs) | Parser hardening (`proptest`), parser conformance corpus, snapshot redaction lint |
| `server_queues_streams` | [grouped/queues_streams.rs](../crates/reddb-server/tests/grouped/queues_streams.rs) | Queue leases/claims/read-wait, durable streams, event filters |
| `server_replication` | [grouped/replication.rs](../crates/reddb-server/tests/grouped/replication.rs) | Primary-replica WAL streaming, relay, basebackup, rebootstrap, failover |
| `server_sql_query` | [grouped/sql_query.rs](../crates/reddb-server/tests/grouped/sql_query.rs) | SQL execution, joins, aggregates, columnar, DML, windows, parity |
| `server_storage_wal` | [grouped/storage_wal.rs](../crates/reddb-server/tests/grouped/storage_wal.rs) | Checkpoints, pager, WAL, B-tree, compaction, forks, vacuum, durability, recovery |
| `server_timeseries_vector_graph` | [grouped/timeseries_vector_graph.rs](../crates/reddb-server/tests/grouped/timeseries_vector_graph.rs) | Time series, vector search, graph, persisted FTS, blockchain, analytics |
| `server_views_indexes_tx` | [grouped/views_indexes_tx.rs](../crates/reddb-server/tests/grouped/views_indexes_tx.rs) | Views, virtual columns, documents, indexes, result cache, transactions |
| `server_wire_http_grpc` | [grouped/wire_http_grpc.rs](../crates/reddb-server/tests/grouped/wire_http_grpc.rs) | gRPC, PGWire, RedWire, query streams, UI bridge, AI transport |

### Shared test helpers

Reuse existing helpers instead of creating new ad hoc utilities:

| Directory | Reusable helpers |
| --- | --- |
| [tests/support/](support/) | `free_port.rs`, `mock_ai_provider.rs`, `prometheus.rs`, `runtime_ext.rs` (for `tests/grouped/`) |
| [tests/common/](common/) | `jwks_server.rs`, `jwt_mint.rs` (OIDC/JWKS auth fixtures) |
| [crates/reddb-server/tests/support/](../crates/reddb-server/tests/support/) | `adr0089_cluster.rs`, `primary_replica_file.rs`, `parser_hardening/`, `stream_helpers.rs`, `tracked_alloc.rs`, `ui_bridge_helpers.rs`, `runtime_ext.rs` (for `reddb-io-server` integration targets) |

## Tests that stay with their package

- Keep private Rust unit tests in the owning module (`#[cfg(test)] mod tests`) so they can access internals without exposing new APIs. Run `cargo test --locked -p reddb-io-wire --lib` for an example.
- Use `crates/<crate>/tests/` for a focused crate's public API (`reddb-types`, `reddb-crypto`, `reddb-rql`, `reddb-wire`, `reddb-file`, `reddb-engine`, `reddb-client`, `reddb-mcu`, `unreliable-libc`). Cargo discovers these targets in their own package. For example, run `cargo test --locked -p reddb-io-wire --test protocol_authority`.
- In `crates/reddb-server/tests/`, place new server-specific cases inside the matching `grouped/<domain>/` harness above. Standalone top-level targets there are reserved for `insta` snapshot suites (`*_snapshots.rs`), `tracked_alloc` global-allocator suites, feature-gated suites (`turbo-crash-inject`, `backend-s3`), and `vault_existing_baseline.rs`.
- Keep driver and package tests beside their manifests under [drivers](../drivers/) and [packages](../packages/). Their language-specific runners use those directories. Share inputs across drivers through the fixture index above.
