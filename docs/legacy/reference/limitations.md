# Limitations

RedDB v0.1 (Beta) has the following known limitations:

## Not Yet Supported

| Feature | Status | Notes |
|:--------|:-------|:------|
| Multi-region replication | Not supported | Planned for v2 |
| Automatic sharding runtime | In progress | Cluster range ownership/routing foundations exist; production automatic placement and distributed serving are not supported yet. See [Cluster Sharding](../architecture/cluster-sharding.md). |
| Full RBAC granularity | Partial | Three roles: admin, write, read |
| Cross-model transactions | Partial (single-node) | Transaction control can cover multiple model paths that use RedDB's shared visibility resolver, but the new history-store MVCC guarantee is table-row-first. Non-table models retain their documented behavior until each path adopts the history-store resolver. Cross-node distributed transactions are not supported. |
| Full SERIALIZABLE isolation | Partial | `BEGIN ISOLATION LEVEL SERIALIZABLE` enables SSI rw-antidependency checks for SQL table rows. Predicate ranges, phantoms beyond materialized logical-row reads, multi-model SSI, and distributed serializability are future work. |
| Autovacuum | Partial (standalone embedded profile) | Paced background collection reclaims obsolete table-row versions after snapshot safety checks. Replicated profiles are excluded. This does not repair arbitrary corrupt pages or shrink the whole file. See [maintenance qualification](../testing/storage-growth-regressions.md#maintenance-cost-under-sustained-load). |
| Historical secondary indexes | Not supported | Table-row correctness uses current indexes with MVCC recheck and fallback. Dedicated historical indexes are future performance work. |
| Distributed query planner | Not supported | Local cost-based planner |
| Full ACID guarantees | Partial | Table-row single-node transaction recovery uses `TxCommitBatch`; distributed and full multi-model history-store ACID guarantees are out of scope. |
| Automatic failover | Not supported | Manual failover only |
| SQL joins across collections | Limited | Single-table joins supported |
| Persistent binary index formats | In progress | Being hardened |
| Streaming query results | Not supported | Full result sets only |
| PG wire binary result format | Not supported | `Parse`/`Bind` extended query is supported; result rows are emitted in text format. |
| Subqueries in `FROM`/`WHERE` | Limited | Only `SELECT ... FROM (SELECT ...) AS alias` for the simple nested-select case lands today. |
| Partition pruning in the planner | Library ready, DDL wiring pending | Pruner (`src/storage/query/planner/partition_pruning.rs`) ships RANGE / LIST / HASH rules with AND tightening + OR widening + conservative fallback. Planner call-site lands in the sprint that follows B5 projections. |
| Append-only tables | Shipped | `CREATE TABLE ... APPEND ONLY` (or `WITH (append_only = true)`) rejects UPDATE / DELETE at parse time. |
| Hypertables (time-range partitioning) | Time column and chunk interval | Use `CREATE HYPERTABLE name TIME_COLUMN ts CHUNK_INTERVAL '1d'`. [Supply fields on insert](../data-models/hypertables.md#sample-fields). |
| Partition TTL | Shipped via `TTL` keyword | `CREATE HYPERTABLE ... TTL '90d'` attaches a default TTL to each new chunk. Per-chunk overrides + `chunks_expiring_within` preview live on the `HypertableRegistry` programmatic API. See [Partition TTL](../data-models/partition-ttl.md). |
| Continuous aggregates | Scalar functions | [Register and refresh one measure per name](../data-models/continuous-aggregates.md). Use a materialized view for grouped SQL results. |
| ClickHouse-style projections | Matcher shipped, maintenance pending | `pick_projection` matcher ships; CDC-driven maintenance + `ALTER TABLE ADD PROJECTION` DDL land in follow-on. |
| Columnar batch execution + SIMD | Library shipped, planner wiring pending | `ColumnBatch` + operators + AVX2 reducers + rayon parallel reducer pool are unit-tested; planner chooser lands next sprint. |

## Performance Considerations

| Scenario | Recommendation |
|:---------|:---------------|
| `FROM ANY` on large databases | Always use `LIMIT`; filter by `collection` |
| Vector search > 1M vectors | Use IVF with `n_probes` tuning |
| Graph analytics on large graphs | Use projections to scope the subgraph |
| Bulk insert > 100K entities | Use bulk endpoints, not individual inserts |
| WAL accumulation | Force periodic checkpoints in long-running servers |

## Known Issues

- The SQL planner does not yet support arbitrary subqueries (`SELECT ... FROM (SELECT ...) AS alias` works; correlated subqueries in `WHERE` are partial).
- Natural language queries are best-effort and may misinterpret complex intent.
- Graph analytics compute over the full graph unless a projection is specified.
- Remote backends (S3, Turso, D1) add significant latency.
- When several clients insert or update the same document at once with
  `INSERT INTO c DOCUMENT ... ON CONFLICT`, some statements fail with
  `serialization conflict` and change nothing. Run a failed statement again.
  With 8 clients writing to one key, about 28% of the statements failed this way.
- A unique index on a graph does not reject a second node with the same value.
  `INSERT INTO g NODE ... ON CONFLICT` adds another node instead of using the
  existing one.
- A row policy written for one kind of data, such as `ON DOCUMENTS OF c` or
  `ON NODES OF g`, also blocks rows that it allows. `UPDATE` and `DELETE` change
  nothing, and `SELECT` on a graph or a time series returns nothing. There is no
  error. Write `ON c` instead, which covers every kind of data in the collection.

Window functions, CTEs (including recursive), and basic aggregates
are **landed** — earlier revisions of this doc listed them as
pending. See
[`src/storage/query/executors/window.rs`](../../src/storage/query/executors/window.rs),
[`src/storage/query/executors/cte.rs`](../../src/storage/query/executors/cte.rs),
and
[`src/storage/query/executors/aggregation.rs`](../../src/storage/query/executors/aggregation.rs)
for the surface.

## Planned for Future Releases

- Full multi-model history-store MVCC rollout
- Distributed query execution + production automatic sharding runtime (see
  [distributed-roadmap.md](../architecture/distributed-roadmap.md))
- Multi-region active-active replication
- Persistent vector index formats (HNSW, IVF saved to disk)
- SQL DDL for hypertables, continuous aggregates, projections
  (engines shipped; parser wiring in the next sprint cycle)
- SIMD / parallel paths wired through the SQL planner (library
  shipped)
