# Cycle Detection

Detect cycles (circular paths) in the graph. Useful for dependency analysis, deadlock detection, and data integrity checks.

## Usage

**Over HTTP, [declare the analysis](../api/http.md#graph-analytics) once before the first call.** Without it,
the answer is `409`. The SQL commands don't need this.

```bash
curl -X POST http://127.0.0.1:5000/graph/analytics/cycles \
  -H 'content-type: application/json' \
  -d '{
    "max_length": 10,
    "max_cycles": 50
  }'
```

## Parameters

| Parameter | Default | Description |
|:----------|:--------|:------------|
| `max_length` | `10` | Maximum cycle length to search |
| `max_cycles` | `100` | Maximum number of cycles to return |

## Response

```json
{
  "cycles": [
    {
      "hop_count": 3,
      "edges": [
        {"source": "1024", "target": "1025", "edge_type": "follows", "weight": 1},
        {"source": "1025", "target": "1026", "edge_type": "follows", "weight": 1},
        {"source": "1026", "target": "1024", "edge_type": "follows", "weight": 1}
      ],
      "nodes": [
        {"id": "1024", "label": "alice", "node_type": "person"},
        {"id": "1025", "label": "bob", "node_type": "person"},
        {"id": "1026", "label": "charlie", "node_type": "person"}
      ]
    }
  ],
  "limit_reached": false
}
```

## Use Cases

| Scenario | What Cycles Mean |
|:---------|:----------------|
| Dependency graphs | Circular dependencies (usually a problem) |
| Workflow engines | Potential infinite loops |
| Network topology | Redundant paths (often desirable) |
| Org charts | Reporting loops (data error) |

## Topological Sort

For DAGs (Directed Acyclic Graphs), compute a valid ordering:

```bash
curl -X POST http://127.0.0.1:5000/graph/analytics/topological-sort \
  -H 'content-type: application/json' \
  -d '{}'
```

If the graph contains a cycle, the answer has `"acyclic": false` and an empty `ordered_nodes`, without an error.

## Clustering Coefficient

Measures how tightly connected a node's neighbors are to each other:

```bash
curl -X POST http://127.0.0.1:5000/graph/analytics/clustering \
  -H 'content-type: application/json' \
  -d '{}'
```

A high clustering coefficient means neighbors tend to also be connected to each other, forming tight clusters.
