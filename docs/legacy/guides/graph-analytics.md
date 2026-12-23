# Graph Analytics Guide

This guide shows how to use RedDB's graph analytics for network analysis, social graphs, and dependency mapping.

## 1. Build a Social Graph

```bash
# Create people
for name in alice bob charlie diana eve frank; do
  curl -X POST http://127.0.0.1:5000/collections/social/nodes \
    -H 'content-type: application/json' \
    -d "{\"label\": \"$name\", \"node_type\": \"person\"}"
done

# Create relationships. The first node of a new database has the ID 1024; use the `rid` from the answers above.
curl -X POST http://127.0.0.1:5000/collections/social/edges \
  -H 'content-type: application/json' \
  -d '{"label": "FOLLOWS", "from": 1024, "to": 1025}'

curl -X POST http://127.0.0.1:5000/collections/social/edges \
  -H 'content-type: application/json' \
  -d '{"label": "FOLLOWS", "from": 1024, "to": 1026}'

curl -X POST http://127.0.0.1:5000/collections/social/edges \
  -H 'content-type: application/json' \
  -d '{"label": "FOLLOWS", "from": 1025, "to": 1026}'

curl -X POST http://127.0.0.1:5000/collections/social/edges \
  -H 'content-type: application/json' \
  -d '{"label": "FOLLOWS", "from": 1026, "to": 1027}'

curl -X POST http://127.0.0.1:5000/collections/social/edges \
  -H 'content-type: application/json' \
  -d '{"label": "FOLLOWS", "from": 1027, "to": 1028}'

curl -X POST http://127.0.0.1:5000/collections/social/edges \
  -H 'content-type: application/json' \
  -d '{"label": "FOLLOWS", "from": 1028, "to": 1029}'
```

## 2. Find Influential People

**Over HTTP, [declare the analysis](../api/http.md#graph-analytics) once before the first call.** Without it,
the answer is `409`. The SQL commands don't need this.

```bash
# Declare every analysis of this guide
for kind in centrality.pagerank centrality.degree centrality.betweenness community.louvain properties cycles; do
  curl -X POST http://127.0.0.1:5000/graph/jobs \
    -H 'content-type: application/json' \
    -d "{\"kind\": \"graph.$kind\"}"
done

# PageRank
curl -X POST http://127.0.0.1:5000/graph/analytics/centrality \
  -H 'content-type: application/json' \
  -d '{"algorithm": "pagerank"}'

# Degree centrality (most connected)
curl -X POST http://127.0.0.1:5000/graph/analytics/centrality \
  -H 'content-type: application/json' \
  -d '{"algorithm": "degree"}'
```

## 3. Detect Communities

```bash
curl -X POST http://127.0.0.1:5000/graph/analytics/community \
  -H 'content-type: application/json' \
  -d '{"algorithm": "louvain"}'
```

## 4. Find Connections

```bash
# Shortest path between two people
curl -X POST http://127.0.0.1:5000/graph/shortest-path \
  -H 'content-type: application/json' \
  -d '{"source": "alice", "target": "frank", "algorithm": "bfs"}'

# Weighted shortest path
curl -X POST http://127.0.0.1:5000/graph/shortest-path \
  -H 'content-type: application/json' \
  -d '{"source": "alice", "target": "frank", "algorithm": "dijkstra"}'

# Negative-weight shortest path
curl -X POST http://127.0.0.1:5000/graph/shortest-path \
  -H 'content-type: application/json' \
  -d '{"source": "alice", "target": "frank", "algorithm": "bellman_ford"}'

# Explore alice's network
curl -X POST http://127.0.0.1:5000/graph/traverse \
  -H 'content-type: application/json' \
  -d '{"source": "alice", "strategy": "bfs", "max_depth": 3}'
```

## 5. Inspect Graph Structure

```bash
curl -X POST http://127.0.0.1:5000/graph/analytics/properties \
  -H 'content-type: application/json' \
  -d '{}'
```

Useful fields in the response:

- `is_connected`
- `is_strongly_connected`
- `is_complete`
- `is_cyclic`
- `is_tree`
- `density`

## 6. Check for Cycles

```bash
curl -X POST http://127.0.0.1:5000/graph/analytics/cycles \
  -H 'content-type: application/json' \
  -d '{"max_length": 5}'
```

## 7. Bridge Detection

Find nodes that bridge different communities:

```bash
curl -X POST http://127.0.0.1:5000/graph/analytics/centrality \
  -H 'content-type: application/json' \
  -d '{"algorithm": "betweenness"}'
```

Nodes with high betweenness centrality are bridges between communities.

## Analytics Pipeline

For a complete analytics pipeline:

1. **Build graph**: Insert nodes and edges
2. **Inspect structure**: Run graph properties
3. **Detect communities**: Run Louvain
4. **Rank importance**: Run PageRank
5. **Find bridges**: Run betweenness centrality
6. **Identify clusters**: Run clustering coefficient
7. **Export results**: Use snapshots and exports
