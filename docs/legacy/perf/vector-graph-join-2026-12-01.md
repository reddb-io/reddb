# Direct vector-to-graph joins in RQL

A vector search can feed a graph join in one statement. Both inputs use
the existing statement snapshot and visibility checks.

```sql
FROM (VECTOR SEARCH embeddings SIMILAR TO [1, 0] MODE EXACT LIMIT 32) AS v
JOIN GRAPH (n:Person) ON v.content = n.id
RETURN v.content AS rid, n.title AS title
```

The bounded-store test exposed a separate graph read bug. After a checkpoint,
`MATCH` visited graph segments in memory and missed nodes moved onto pages.
Graph materialization now captures the existing paged cursor under the checkpoint
publication lock. The cursor merges the base and pending writes. RLS still
evaluates the visible entities outside the storage locks.

A release smoke test checked inner and left joins with repeated vector matches
and a missing graph RID. Result values and order agreed with separate vector
and graph queries live, after process exit and replay, and after checkpoint
and reopen. The qualified vector projection was included in this validation.

## Paired measurement

A 16,000-node graph used 1,024-byte text bodies. Exact search over 256 vectors
returned 32 distinct graph RIDs. The reference ran vector search and one
`MATCH ... WHERE n.id IN (...)`, then assembled results in vector order.
The candidate ran the single RQL statement. Both arms used the same release
binary and copied the same checkpointed fixture. Four alternating pairs
returned identical ordered rows.

| Median | Two filtered requests | Direct RQL |
| --- | ---: | ---: |
| End-to-end time | 340.74 ms | 374.34 ms |
| Server peak working set | 138.84 MiB | 144.16 MiB |
| Server process reads | 36.30 MiB | 36.31 MiB |

The direct path still materializes the graph and builds the join index.
For a simple node pattern, the next performance step is to use the top-k
RIDs to select graph candidates before hydrating their properties. A test
must preserve visibility, duplicate matches and unmatched rows.

## Queue and cache references

A queue inspection included a delayed message that `PEEK` withheld.
A cache batch read preserved key order and duplicates, including misses,
and reflected TTL expiry and tag invalidation. These observations provide
reference results for future joins over both sources.

[Paired measurement data](../../../bench/results/vector-graph-join-2026-12-01/filtered-pairs.json)
