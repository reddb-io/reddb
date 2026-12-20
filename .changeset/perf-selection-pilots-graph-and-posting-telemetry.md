---
"@reddb-io/cli": patch
---

Selection Pilots 1 & 2 (`selection/README.md` §1–§2):
- Graph bidirectional shortest path (`runtime/search_graph/pathfinding.rs`): keep oriented numeric `EntityId` endpoints (`NumericPathEdge`, 48 B vs 80 B) during indexed BFS traversal and defer decimal string formatting until `join_paths` returns the winning path, preserving exact path order, tie-breaking, weight bits, `nodes_visited`, RLS, work budgets, and peak output memory admission while slashing hub endpoint conversions and predecessor memory charge.
- Secondary hash index (`storage/unified/hash_index.rs`): add cache-line-padded, relaxed-atomic passive off-lock skew telemetry (`hash_index_many_posting_skew_snapshot`) sampling `CompactPostings::Many` posting-length distribution, duplicate rate, and out-of-order ID lag strictly outside shard write locks with zero behavior or layout change.
