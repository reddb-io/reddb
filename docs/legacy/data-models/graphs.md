# Graphs

RedDB includes a first-class graph engine for nodes, edges, traversals, pathfinding, and analytics. The graph model is fully integrated with the query engine and shares the same storage layer as tables and vectors.

## SQL First

Graph usage in RedDB is not an afterthought. The query engine has graph-native commands, so the shortest explanation is with query examples:

```sql
MATCH (a:person)-[r:REPORTS_TO]->(b:person)
RETURN a.name, b.name, r.since
```

```sql
GRAPH TRAVERSE FROM 'alice' STRATEGY bfs DIRECTION outgoing MAX_DEPTH 3
```

```sql
GRAPH SHORTEST_PATH FROM 'alice' TO 'charlie' ALGORITHM dijkstra
```

```sql
GRAPH CENTRALITY ALGORITHM pagerank
```

```sql
PATH FROM 'web-01' TO 'db-01' ALGORITHM bfs DIRECTION both
```

## RedDB IDs

Every graph node and edge is an item with a unique RedDB ID exposed as `rid`.
Queries show the two ends of an edge as `from_rid` and `to_rid`.

> **First user-inserted item gets `rid = 1024`.** Ids `1..1023` in every new
> database are reserved for internal collection-descriptor and config-default
> records the engine seeds during bootstrap; the allocator is bumped to the
> fixed floor (`FIRST_USER_ENTITY_ID = 1024`) after seeding, so the first user
> id is **stable** regardless of how many config defaults a build ships (it no
> longer drifts up by one per added default). Stable across in-memory
> and on-disk databases — do not hardcode lower ids, and do not assume `1`
> in tests or migrations. If you need the assigned RedDB ID for application use,
> read it back from `INSERT ... RETURNING rid` or `INSERT ... RETURNING *` rather than
> guessing.
>
> This offset is regression-pinned by the first-user-id allocation test — see
> [docs/engine/file-format.md](../engine/file-format.md) for the
> descriptor-allocation rationale.

## Creating Nodes

<!-- tabs:start -->

#### **HTTP**

```bash
curl -X POST http://127.0.0.1:5000/collections/social/nodes \
  -H 'content-type: application/json' \
  -d '{
    "label": "alice",
    "node_type": "person",
    "properties": {
      "name": "Alice Johnson",
      "department": "engineering",
      "level": "senior"
    }
  }'
```

#### **gRPC**

```bash
grpcurl -plaintext \
  -d '{
    "collection": "social",
    "payloadJson": "{\"label\":\"alice\",\"node_type\":\"person\",\"properties\":{\"name\":\"Alice Johnson\"}}"
  }' \
  127.0.0.1:55055 reddb.v1.RedDb/CreateNode
```

#### **Rust (Embedded)**

```rust
let node_rid = db.node("social", "alice")
    .node_type("person")
    .property("name", "Alice Johnson")
    .property("department", "engineering")
    .save()?;
```

<!-- tabs:end -->

## Creating Edges

Edges connect two nodes with a labeled, optionally weighted relationship:

```bash
curl -X POST http://127.0.0.1:5000/collections/social/edges \
  -H 'content-type: application/json' \
  -d '{
    "label": "REPORTS_TO",
    "from": 1024,
    "to": 1025,
    "weight": 1.0,
    "properties": {
      "since": "2023-06-01"
    }
  }'
```

## Edge Properties

| Field | Required | Description |
|:------|:---------|:------------|
| `label` | Yes | Relationship type (e.g. `REPORTS_TO`, `FOLLOWS`) |
| `from` | Yes | RedDB ID of the source node |
| `to` | Yes | RedDB ID of the target node |
| `weight` | No | Numeric weight (default `1.0`) |
| `properties` | No | Arbitrary key-value properties |
| `metadata` | No | Operational metadata |

The HTTP request calls these fields `from` and `to`. In SQL you can write `from_rid` and `to_rid`,
and queries return these names. **Take the IDs from the answers of the node requests:** an edge to an
ID that doesn't exist is stored without an error.

## Updating Nodes and Edges

Graph mutations use explicit `NODES` and `EDGES` targets:

```sql
UPDATE social NODES
SET visits += 1
WHERE label = 'alice'
RETURNING rid, label, visits
```

```sql
UPDATE social EDGES
SET weight += 0.5
WHERE label = 'FOLLOWS' AND from_rid = 1024
RETURNING rid, from_rid, to_rid, weight
```

Mutability rules in the first multi-model update version:

| Item | Immutable | Mutable |
|:-----|:----------|:--------|
| Node | `rid`, `label` | `node_type`, properties |
| Edge | `rid`, `label`, `from_rid`, `to_rid` | `weight`, properties |

`WHERE` and `SET` see node/edge fields, properties, and the public envelope.
Compound assignment (`+=`, `-=`, `*=`, `/=`, `%=`) requires an existing,
non-null numeric field; arithmetic or domain errors abort the whole statement.
`ORDER BY ... LIMIT` and `RETURNING` work the same as on rows.

## Graph Traversal

Traverse the graph from a starting node:

```bash
curl -X POST http://127.0.0.1:5000/graph/traverse \
  -H 'content-type: application/json' \
  -d '{
    "source": "alice",
    "direction": "outgoing",
    "max_depth": 3,
    "strategy": "bfs"
  }'
```

| Parameter | Options | Default |
|:----------|:--------|:--------|
| `direction` | `outgoing`, `incoming`, `both` | `outgoing` |
| `strategy` | `bfs`, `dfs` | `bfs` |
| `max_depth` | any positive integer | `3` |

SQL form:

```sql
GRAPH TRAVERSE FROM 'alice' STRATEGY bfs DIRECTION outgoing MAX_DEPTH 3
```

```sql
GRAPH TRAVERSE FROM 'alice' STRATEGY dfs DIRECTION both MAX_DEPTH 2
```

## Shortest Path

Find the shortest path between two nodes:

```bash
curl -X POST http://127.0.0.1:5000/graph/shortest-path \
  -H 'content-type: application/json' \
  -d '{
    "source": "alice",
    "target": "charlie",
    "algorithm": "bellman_ford"
  }'
```

Algorithms:
- `bfs`: shortest path by hop count
- `dijkstra`: weighted shortest path (non-negative weights)
- `astar`: shortest path guided by a heuristic
- `bellman_ford`: shortest path with negative weights, and detection of negative cycles

SQL form:

```sql
GRAPH SHORTEST_PATH FROM 'alice' TO 'charlie' ALGORITHM dijkstra
```

```sql
GRAPH SHORTEST_PATH FROM 'alice' TO 'charlie' ALGORITHM bellman_ford
```

```sql
PATH FROM 'alice' TO 'charlie' ALGORITHM bfs DIRECTION both
```

## Graph Analytics

RedDB provides built-in graph analytics.

**Over HTTP, [declare the analysis](../api/http.md#graph-analytics) once before the first call.** Without it,
the answer is `409`. The SQL commands don't need this.

### Centrality

```bash
curl -X POST http://127.0.0.1:5000/graph/analytics/centrality \
  -H 'content-type: application/json' \
  -d '{"algorithm": "pagerank"}'
```

Available algorithms: `degree`, `closeness`, `betweenness`, `eigenvector`, `pagerank`.

SQL form:

```sql
GRAPH CENTRALITY ALGORITHM pagerank
```

### Community Detection

```bash
curl -X POST http://127.0.0.1:5000/graph/analytics/community \
  -H 'content-type: application/json' \
  -d '{"algorithm": "louvain", "max_iterations": 100}'
```

Algorithms: `louvain`, `label_propagation`.

SQL form:

```sql
GRAPH COMMUNITY ALGORITHM louvain MAX_ITERATIONS 100
```

### Connected Components

```bash
curl -X POST http://127.0.0.1:5000/graph/analytics/components \
  -H 'content-type: application/json' \
  -d '{"mode": "weakly_connected"}'
```

SQL form:

```sql
GRAPH COMPONENTS MODE weakly_connected
```

### Cycle Detection

```bash
curl -X POST http://127.0.0.1:5000/graph/analytics/cycles \
  -H 'content-type: application/json' \
  -d '{"max_length": 10, "max_cycles": 50}'
```

In SQL, `MAX_LENGTH` bounds the length of each cycle. Use the HTTP request above to also limit how many cycles are returned.

```sql
GRAPH CYCLES MAX_LENGTH 10
```

### Additional Analytics

| Endpoint | Description |
|:---------|:------------|
| `POST /graph/analytics/clustering` | Clustering coefficient |
| `POST /graph/analytics/hits` | HITS (hubs and authorities) |
| `POST /graph/analytics/topological-sort` | Topological ordering |
| `POST /graph/analytics/properties` | Connectivity, completeness, cyclicity, density |
| `POST /graph/analytics/pagerank/personalized` | Personalized PageRank from the nodes in `seeds` |

### Graph Properties

```bash
curl -X POST http://127.0.0.1:5000/graph/analytics/properties \
  -H 'content-type: application/json' \
  -d '{}'
```

SQL form:

```sql
GRAPH PROPERTIES
```

## Trees

A tree is a part of a graph in which each node has one parent. Its nodes and edges are ordinary
nodes and edges of the graph. The label of the edges is `TREE_CHILD`.

```sql
CREATE GRAPH org;
CREATE TREE staff IN org ROOT LABEL 'Ann' MAX_CHILDREN 3;

-- The answer to CREATE TREE has the id of the root, for example 1030
TREE INSERT INTO org.staff PARENT 1030 LABEL 'Bob' PROPERTIES {role: 'sales'};
TREE INSERT INTO org.staff PARENT 1030 LABEL 'Cid' POSITION FIRST;

TREE MOVE org.staff NODE 1038 TO PARENT 1034;
TREE DELETE org.staff NODE 1034;
```

| Command | What it does |
|:--|:--|
| `CREATE TREE [IF NOT EXISTS] t IN g ROOT LABEL l MAX_CHILDREN n` | Makes the tree and its root, and answers with `root_id` |
| `TREE INSERT INTO g.t PARENT id LABEL l` | Adds a node, and answers with its `node_id`. Optional: `TYPE`, `PROPERTIES {…}`, `METADATA {…}`, `MAX_CHILDREN n` for this node, and `POSITION FIRST` or `LAST` |
| `TREE MOVE g.t NODE id TO PARENT id` | Moves a node with everything below it. `POSITION` works here too |
| `TREE DELETE g.t NODE id` | Removes a node and everything below it. With the root, the tree is gone |
| `TREE VALIDATE g.t` | Checks the tree and lists what is wrong with it |
| `TREE REBALANCE g.t [DRY RUN]` | Places the nodes again, so that the tree is as flat as `MAX_CHILDREN` allows. `DRY RUN` only shows the new places |
| `DROP TREE [IF EXISTS] t IN g` | Removes the tree with all its nodes |

A node that already has `MAX_CHILDREN` children takes no more: `TREE INSERT` is then an error.

**Each command is one write.** If the server stops in the middle of a command, the whole change is
there after the start, or nothing of it, on replicas too. Commands on the same tree wait for each
other.

[Keep a large tree in a graph of its own](../reference/limitations.md#known-issues).

## Graph Projections

Create named projections that filter nodes and edges for analytics:

```bash
grpcurl -plaintext \
  -d '{
    "name": "engineering-team",
    "source": "social",
    "node_labels": ["alice", "bob", "charlie"],
    "node_types": ["person"],
    "edge_labels": ["REPORTS_TO", "COLLABORATES"]
  }' \
  127.0.0.1:55055 reddb.v1.RedDb/SaveGraphProjection
```

## Graph Query via SQL

Use `MATCH` syntax in the query engine:

```sql
MATCH (a:person)-[r:REPORTS_TO]->(b:person) RETURN a.name, b.name, r.since
```

More examples:

```sql
MATCH (a:person)-[r:COLLABORATES]->(b:person)
WHERE a.department = 'engineering'
RETURN a.name, b.name, r."weight"
```

```sql
MATCH (svc:service)-[r:DEPENDS_ON]->(dep:service)
RETURN svc.name, dep.name
```

You can also inspect graph entities through the universal envelope:

```sql
FROM ANY WHERE kind = 'node' AND collection = 'social' LIMIT 20
```

```sql
FROM ANY WHERE kind = 'edge' AND collection = 'social' LIMIT 20
```

## Profiles & Universal TTL Cascade (ADR 0087)

Under ADR 0087, `CollectionModel::Graph` supports two typed profiles surfaced in `red.collections` (`model = 'graph'`):

- **`standard`** (`CREATE GRAPH <name>`): general property graph with nodes, directed weighted edges, traversals, pathfinding, and graph analytics.
- **`tree`** (`CREATE TREE <name> IN <graph> ROOT LABEL <label> MAX_CHILDREN <n>`): hierarchical tree profile over the same graph storage core.

Graph collections participate in Universal TTL (`WITH TTL` / `WITH EXPIRES AT`). When a `GraphNode` expires, the deadline sweeper automatically cascades deletion to all incident `GraphEdge`s so dangling edges never accumulate. In cluster mode, sweeps run strictly on the Range Owner and replicate node + cascaded edge deletes to hot mirrors.

See [Graph Commands](/query/graph-commands.md) for the full graph query syntax.
