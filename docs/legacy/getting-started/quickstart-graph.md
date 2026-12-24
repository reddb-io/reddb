# Quickstart: Graphs

Model entities and their relationships, then traverse them. The **graph**
model is a semantic layer over a `collection` (the universal container): nodes
and edges live in one `network` collection, and RedDB runs pathfinding over
them.

## 1. Start RedDB

```bash
docker run --rm \
  -e REDDB_NO_AUTH=true \
  -p 127.0.0.1:5050:5050 \
  -p 127.0.0.1:55055:55055 \
  -p 127.0.0.1:5000:5000 \
  ghcr.io/reddb-io/reddb:latest
```

This server has no login. Keep `127.0.0.1:`, so that only your computer can reach it.

Connect with `red connect 127.0.0.1:55055` (or POST to
`http://127.0.0.1:5000/query`).

## 2. Insert nodes

Give each node a stable label. Graph edges and path queries accept these labels,
so the application does not need to guess storage-assigned `rid` values:

```sql
INSERT INTO network NODE (label, node_type, role) VALUES ('gateway', 'Host', 'gateway');
INSERT INTO network NODE (label, node_type, role) VALUES ('app', 'Host', 'application');
INSERT INTO network NODE (label, node_type, role) VALUES ('db', 'Host', 'database');
```

## 3. Connect them with weighted edges

```sql
INSERT INTO network EDGE (label, from, to, weight) VALUES ('connects', 'gateway', 'app', 1.0);
INSERT INTO network EDGE (label, from, to, weight) VALUES ('connects', 'app', 'db', 1.0);
INSERT INTO network EDGE (label, from, to, weight) VALUES ('connects', 'gateway', 'db', 5.0);
```

> [!NOTE]
> After RedDB has saved a node to disk (at a checkpoint or a restart),
> `INSERT ... EDGE` doesn't find it by its label. The error is
> `no graph node with label 'app'`, although the node is there. Read the IDs with
> `SELECT rid, label FROM network` and use them:
> `INSERT INTO network EDGE (label, from_rid, to_rid, weight) VALUES ('connects', 1030, 1031, 1.0);`

## 4. Your first meaningful result

Find the cheapest path from the gateway to the database. Dijkstra prefers the
two 1.0-weight hops over the single 5.0 edge:

```sql
GRAPH SHORTEST_PATH 'gateway' TO 'db' ALGORITHM dijkstra;
```

```text
 hop_count | total_weight
-----------+-------------
 2         | 2.0
```

## Where to go next

- [Graphs](/data-models/graphs.md) — nodes, edges, and properties
- [Graph commands](/query/graph-commands.md) — traversals and analytics
