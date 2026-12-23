# Example Environments

These Docker Compose files are the quickest way to exercise RedDB deployment modes locally.
They build the RedDB image from your checkout with Compose `build:` entries,
so they do not require access to `ghcr.io/reddb-io/reddb`.

Available profiles:

- `min`: one local server only
- `replica`: primary + one replica
- `full`: primary + two replicas
- `remote`: primary + replica + Floci S3 emulator for remote snapshot/WAL tests
- `backup`: single server + Floci for online backups to S3. See [Back up and restore](../docs/legacy/operations/backup.md)
- `serverless`: single remote-backed node + Floci for serverless-style readiness/warmup flows
- `cluster`: three symmetric cluster-shape members with stable identity/discovery env

Each Compose profile sets the same storage contract consumed by the CLI:
`REDDB_STORAGE_PRESET`, `REDDB_STORAGE_PROFILE`, `REDDB_STORAGE_PACKAGING`, and
`REDDB_REPLICA_COUNT`. The `cluster` profile is a declarative symmetric
container shape with stable identity/discovery env; today each member still runs
the standalone process role with `REDDB_STORAGE_PRESET=cluster` until the
cluster supervisor and range ownership runtime mature.

Port convention:

- `5000` and nearby `50xx` host ports are product-facing HTTP/RedWire surfaces.
- `55055` and nearby `55xxx` host ports are infrastructure/control-plane
  surfaces such as gRPC, TLS/extra listeners, and local Floci endpoints.

Quick commands:

```bash
make env-up PROFILE=replica
make env-logs PROFILE=replica
make env-down PROFILE=replica
```

For automated validation, use the test-owned compose files under `testdata/compose/`.

Run validations:

```bash
make test-env PROFILE=replica
make test-env PROFILE=remote
make test-env PROFILE=serverless
```

The human-facing examples mount `examples/container-config.json` at
`/etc/reddb/config.json`. The file only sets settings that the database hasn't stored yet, and
most of them are stored at the first start. Set the log with `--log-level` and `--log-format`,
slow queries with `RED_SLOW_QUERY_THRESHOLD_MS`, and backups as described in
[Make online backups regularly](../docs/legacy/operations/backup.md#make-online-backups-regularly).

The environment test harness does two things:

- shell/control-plane checks against the HTTP endpoints
- ignored Rust integration tests in `tests/integration_external_env.rs`

If you want to keep a stack running and only re-run the Rust suite:

```bash
KEEP_UP=1 make test-env-shell PROFILE=replica
make test-env-rust PROFILE=replica
```
