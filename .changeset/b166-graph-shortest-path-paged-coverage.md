---
"@reddb-io/cli": patch
---

Fix wrong `GRAPH SHORTEST_PATH` results with `ALGORITHM bidirectional_bfs` and numeric node IDs. When some of the graph was on disk, the query could report that no path exists or return a longer path than the shortest one (B-166).
