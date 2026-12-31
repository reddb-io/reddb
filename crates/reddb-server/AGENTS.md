# reddb-server Agent Notes

## Module layout (`crates/reddb-server/src/`)

| Directory | Responsibility |
| --- | --- |
| `storage/` | Unified store, WAL, checkpoints, page/index persistence, FTS index, backups, encryption, and recovery. |
| `runtime/` | Query execution, fast paths, MVCC/visibility, DDL/DML, search, views, queues, streams, and background maintenance. |
| `cluster/` | Live cluster coordinator, distributed 2PC, placement advisor/reconciler, range migration, and stateless router. |
| `replication/` | Primary-replica WAL streaming, outbox, snapshot install, supervisor elections, and failover. |
| `server/` | HTTP/HTTPS routes, admin/ops handlers, Prometheus `/metrics`, TLS/SIGHUP reload, and rate/request limits. |
| `grpc/` | gRPC services (query, replication, topology streaming, distributed transactions, mTLS peer identity). |
| `wire/` | RedWire and PostgreSQL wire protocol servers and codecs. |
| `auth/` | Users, roles, JWT/JWKS, tenancy, RLS policies, masking, and encrypted vault. |
| `service_cli/`, `cli/`, `service_router/`, `transport/` | `red server` / `red replica` / `red router` bootstrap, startup policy, signal handling, and listener lifecycle. |
| `application/`, `presentation/`, `mcp/`, `edge_sync/`, `telemetry/` | Application/DTO layers, MCP server, edge sync, and tracing/OTel telemetry. |

## Test placement in `reddb-server`

- **Private unit tests**: place `#[cfg(test)] mod tests` beside the code in `crates/reddb-server/src/` and run with `cargo test --locked -p reddb-io-server --lib <filter>`.
- **General integration tests**: place cross-feature SQL, runtime, CLI, auth, replication, or HTTP/gRPC tests under the matching domain in root `tests/grouped/` (see `../../tests/README.md`) so they share a compiled harness binary.
- **`crates/reddb-server/tests/`**: reserve for tests that need `reddb-server`-only `dev-dependencies` (`insta`, `proptest`, `tokio-tungstenite`) or `crates/reddb-server/tests/support/` (parser hardening snapshots, multi-node cluster E2E, `primary_replica_file`). Search existing files in both `crates/reddb-server/tests/` and `tests/grouped/` before creating a new standalone test file.

## Parser coverage

Run `make coverage-parser` from the repository root to write the LCOV report
to `target/parser.lcov`. Coverage of the parser and lexer is advisory. The
target is 90% per file.

For a terminal report run `cargo llvm-cov --lib -p reddb-io-server -- storage::query`.
