# Durable commits on one table and separate tables

The release diagnostic ran 46,000 single-row autocommit increments in each
of two cases with eight writers. Each writer owned an independent key. In the
second case the fixture distributed the same 64 counter rows across eight
tables, one table per writer. Both arms used a file-backed runtime on Windows,
grouped synchronous durability with the coalescing window set to zero, and a
1 GiB memory budget. This run gives one long observation per arm.

| Metric | One table | Eight tables |
| --- | ---: | ---: |
| p99 (ms) | 29.96 | 21.20 |
| Operations/s | 515 | 810 |
| WAL coordinator syncs | 46,145 | 46,174 |
| Acknowledged commits per coordinator sync | 0.997 | 0.996 |
| Mean caller WAL wait (ms) | 1.72 | 1.11 |
| Requests entering the row-publication queue | 0 | 0 |

Every one of the 92,000 acknowledged increments matched after immediate
process exit. The same checks passed after checkpoint and reopen. Separating
the tables reduced p99 in this comparison. Both arms still performed about
one WAL sync per commit.

A 4,096-operation check per layout at the default 200 µs window also sent
zero requests to the row-publication queue and recorded 4,121 and 4,181
coordinator syncs, respectively. The extra syncs include coordination
outside the measured update batches. Both runs passed the same recovery checks.

The runtime also fences mutation and its WAL append under the store's publication
lock. That protects the checkpoint's frozen generation across collections.
The diagnostic confirms that this UPDATE path bypasses the existing
row-publication queue. The next experiment can route independent eligible
updates through that queue and retain the single checkpoint fence per group.
[Publication fence](https://github.com/reddb-io/reddb/blob/eecf9d2a7f372c84a6b07ed698cf139377ba10d2/crates/reddb-server/src/application/ports_impls_entity.rs#L1392)
Â· [Row-publication queue](https://github.com/reddb-io/reddb/blob/eecf9d2a7f372c84a6b07ed698cf139377ba10d2/crates/reddb-server/src/storage/unified/store/row_publication.rs)

Run the diagnostic with `REDDB_GROUP_COMMIT_WINDOW_US=0` and
`REDDB_COMMIT_BENCH_CASE=8-separate` or `8-tables`.

```powershell
cargo test --release --locked -p reddb-io-server --lib -j 2 persistent_commit_matrix -- --ignored --nocapture
```

[Measurements](../../../bench/results/durable-commit-independent-tables-2026-12-01/summary.json)
