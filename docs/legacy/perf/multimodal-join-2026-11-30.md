# Joining a table with wide documents

The fixture contains 16,000 documents, each with a deterministic 3,072-byte
body. A table contains nine integer keys. Eight keys match two documents each,
and one key has no document. Other documents include missing and null keys.
All three statements must return the same 16 ordered pairs. The timed queries
project the owner and the document sequence number.

| Case | Input to the join |
| --- | --- |
| Direct | Document collection |
| Projected | Subquery selecting just owner and sequence from the collection |
| Prefiltered | The same subquery with an explicit `owner IN (...)` for the fixture's keys |

The harness uses one RedDB binary per capture and starts a new server for
each case. It reads the same checkpointed fixture with bounded paged storage,
a 1 GiB process budget and result caching disabled. Each launch gets a fresh
engine cache. The OS cache can stay warm. Process read bytes include cached
I/O and any other reads charged to the process. Sampled RSS includes the server
and its caches.

## Results

RedDB 1.43.19 at `3ba44e0b392067a658405bfecdb0b481347c9b43` ran on Windows
over loopback. Each case used six server launches and eight warm requests
per launch. All 162 join responses matched all 16 rows in order.

| Case | First request, median | Warm request, median | First request peak RSS, median | First request process reads, median |
| --- | ---: | ---: | ---: | ---: |
| Direct | 868.78 ms | 694.72 ms | 201.51 MiB | 75.117 MiB |
| Projected | 1,123.54 ms | 794.82 ms | 222.73 MiB | 75.250 MiB |
| Prefiltered | 315.06 ms | 221.75 ms | 127.41 MiB | 74.797 MiB |

The selective filter cut first-request latency by 64% and peak RSS by 37%.
Process reads fell by 0.4%. Projecting two fields alone increased both time
and memory in this workload. An initial capture on checkpoint stack commit
`83fe2b26f7dfac5cc996574b2501883b136ae7da` showed the same ordering.
[Measurements and plans](../../../bench/results/multimodal-join-2026-11-30/join.json)

## Executor behavior

The canonical join materializes both child plans before dispatching to a
matching strategy. `IndexedNestedLoop` builds a temporary map from the right
records. The paged hash index supports single-key lookups. Its multi-key
`IN` union can serve resident postings and falls back when the index is
paged. The standalone document probe's `EXPLAIN` includes an `index_seek`
estimate. `EXPLAIN ANALYZE` for ordinary SELECT is unavailable on this build,
so the estimate cannot establish which records were read.
[Join dispatch](../../../crates/reddb-server/src/runtime/query_exec/join.rs)
· [Indexed join](../../../crates/reddb-server/src/runtime/join_filter/joins.rs)
· [Hash candidate lookup](../../../crates/reddb-server/src/storage/unified/hash_index.rs)

PGRust can let a columnar access method supply dictionary codes without
expanding those columns into values, and its batch executor can skip rejected
positions using a bitmap. RedDB could test the same principle in its own
storage model. An indexed source would return a bounded set of native keys
and visible RIDs, then resolve document bodies for surviving pairs. Before an
automatic rewrite, the candidate lookup needs to cover the join's native
equality semantics. Duplicate postings, nulls, missing fields, mixed numeric
representations, snapshots, tenant visibility and outer joins all need
explicit checks.
[PGRust batch executor](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/executor/exectuples/src/batch.rs)

## Point reads by RID

The baseline returned a document for `WHERE rid = <rid>` before checkpoint
and returned an empty result after checkpoint and reopen. Both an integer and
a quoted RID reproduced the problem. `WHERE rid IN (<rid>)` still found the
document after reopen. The statement snapshot sent the point lookup through
the resident version map, which had lost the row to paged storage.

The patch uses the existing fallible version resolver for point reads. It
can read a checkpointed row and select its visible version. Compound
predicates go through the usual filter evaluation. The regression test checks
both RID spellings, a rejecting residual predicate, checkpoint eviction and
reopen.
[Regression test](../../../crates/reddb-server/src/runtime/query_exec/table.rs)

With the matching RIDs supplied in advance, six fresh runs on the large
fixture each returned all 16 rows through 16 individual RQL point reads.
The medians for the complete batch were 11.89 ms, 496 KiB of process reads,
and 51.44 MiB peak RSS. Candidate discovery is outside this measurement.
These samples isolate document fetches in a shared-host diagnostic, with a
local release test build running at the same time.
[Point-read measurements](../../../bench/results/multimodal-join-2026-11-30/rid.json)

## Other multimodal sources

Smoke tests on the release build from `3ba44e0b392067a658405bfecdb0b481347c9b43`
checked these entry points:

| Source | Observed behavior |
| --- | --- |
| Vector and graph | Exact top-1 returned a node RID stored as text in vector content. `MATCH (n:person) WHERE n.id = '<rid>'` returned the expected node. A table could join to either result directly. |
| Vector and graph in one statement | `FROM (VECTOR SEARCH ...)` was rejected by the parser. A table followed by `JOIN VECTOR SEARCH ... JOIN GRAPH ...` stopped at the second `JOIN`. Putting the table/vector join in a SELECT subquery reached an execution error for a join-shaped FROM subquery. |
| Queue | A delayed message appeared through `SELECT * FROM QUEUE jobs`. `QUEUE PEEK jobs 5` and `QUEUE POP jobs` returned no rows for that fixture. `JOIN QUEUE jobs` was rejected by the parser. |
| Blob cache | The HTTP multi-get returned a hit for the live key and a miss for the absent key. Reading the original key after invalidation was a miss. These APIs resolve a namespace and key at read time. |

The graph smoke used immutable fixture data across the two requests. Queue
inspection and delivery had different visibility in the delayed case.
Native Blob Cache was tested through its API, with the query-result cache
outside this workload.
