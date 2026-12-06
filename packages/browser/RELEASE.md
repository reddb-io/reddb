RedDB Browser 0.9.1 adds directed shortest paths to the embedded Rust engine in the browser.
Search a named graph from multiple source labels to multiple destination labels in one query.

```sql
SELECT * FROM directed_path_edges(
  flight_network, 'dijkstra', '["LIS"]', '["FCO","CIA"]'
) ORDER BY step;
```

Each row contains the step, the exact edge RID, the source and destination labels and the native edge weight. Use BFS for the fewest legs or Dijkstra for the lowest total weight. An optional fifth JSON array restricts the allowed node labels. The search respects graph direction, parallel edges, snapshot visibility and graph read policies.
