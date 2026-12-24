# HNSW Index

Hierarchical Navigable Small World (HNSW) is RedDB's primary index for approximate nearest neighbor (ANN) search.

## Overview

HNSW builds a multi-layer graph where:

- Layer 0 contains all vectors
- Higher layers contain exponentially fewer vectors
- Search starts at the top layer and descends
- Each layer uses greedy search to approach the query

```mermaid
flowchart TB
    subgraph "Layer 2 (sparse)"
        A2[v1] --- B2[v5]
    end
    subgraph "Layer 1 (medium)"
        A1[v1] --- B1[v3] --- C1[v5] --- D1[v8]
    end
    subgraph "Layer 0 (dense - all vectors)"
        A0[v1] --- B0[v2] --- C0[v3] --- D0[v4] --- E0[v5] --- F0[v6] --- G0[v7] --- H0[v8]
    end
```

## When to Use

| Scenario | Recommendation |
|:---------|:---------------|
| < 10K vectors | Flat index (exact) is sufficient |
| 10K - 1M vectors | HNSW provides the best speed/recall trade-off |
| > 1M vectors | Consider IVF or tiered search |

## Parameters

| Parameter | Default | Description |
|:----------|:--------|:------------|
| `M` | 16 | Max connections per node per layer |
| `ef_construction` | 100 | Size of dynamic candidate list during build |
| `ef_search` | 50 | Size of dynamic candidate list during search |

- Higher `M` = more connections = better recall, more memory
- Higher `ef_construction` = better index quality, slower build
- Higher `ef_search` = better recall, slower queries

These values are fixed. The settings `storage.hnsw.*` don't change them.

## Performance

| Metric | Typical Value |
|:-------|:-------------|
| Build time | O(n log n) |
| Search time | O(log n) |
| Memory overhead | ~1.5x vector data size |
| Recall@10 | 95-99% (depends on parameters) |

## Usage

HNSW is the default index for vector similarity search:

```ts
const rows = await db.query(
  "SEARCH SIMILAR $1 COLLECTION embeddings LIMIT $2",
  [new Float32Array([0.12, 0.91, 0.44]), 10],
);
```

Bind vectors and user-selected limits through `db.query(sql, params)` rather
than building SQL strings. The parameterized query design is tracked in
[ADR #352](https://github.com/reddb-io/reddb/issues/352) until the local ADR
lands.

HTTP clients can use the typed JSON endpoint instead of SQL text:

```bash
curl -X POST http://127.0.0.1:5000/collections/embeddings/similar \
  -H 'content-type: application/json' \
  -d '{
    "vector": [0.12, 0.91, 0.44],
    "k": 10
  }'
```

## Distance Metrics

HNSW supports multiple distance metrics:

| Metric | Formula | Use Case |
|:-------|:--------|:---------|
| Cosine | 1 - cos(a, b) | Text embeddings, normalized vectors |
| Euclidean | L2 distance | Image features, spatial data |
| Dot Product | -dot(a, b) | Recommendation scores |
