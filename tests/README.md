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

The root [Cargo manifest](../Cargo.toml) disables automatic discovery. Grouping cases into shared binaries avoids linking the database once for every file.

1. Find the closest case under `tests/grouped/<domain>/`. Search its filename in `tests/grouped/*.rs` to find the harness.
2. Add your case to that module, or put a new file beside it and register it with a relative `#[path = "..."] mod ...;` in the same harness. For example, [auth_iam_security.rs](grouped/auth_iam_security.rs) loads [auth_tenant_isolation.rs](grouped/auth_security/auth_tenant_isolation.rs). Reuse [support](support/) and [common](common/) for shared setup.
3. Run the matching `--test` target with the module filter and confirm the expected tests ran. Run `node --test tests/contracts/ci-contract.test.mjs` to check registration and `python3 scripts/ci/check_feature_tests.py` for feature coverage.

Reserve a top-level `tests/*.rs` file for a separate `[[test]]` target with its own build requirements, such as [the S3 archive suite](serverless_wal_archive.rs).

## Tests that stay with their package

- Keep private Rust unit tests in the owning module so they can access internals without exposing new APIs. Run `cargo test --locked -p reddb-io-wire --lib` for an example.
- Use `crates/<crate>/tests/` for one crate's public API. Cargo discovers these targets in their own package. For example, run `cargo test --locked -p reddb-io-wire --test protocol_authority`.
- Keep driver and package tests beside their manifests under [drivers](../drivers/) and [packages](../packages/). Their language-specific runners use those directories. Share inputs across drivers through the fixture index above.
