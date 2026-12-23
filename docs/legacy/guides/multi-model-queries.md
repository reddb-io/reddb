# Multi-Model Queries — Tables + Graphs + Vectors in One Query

RedDB stores tables, graphs, and vectors in the same database. This guide walks through a realistic scenario where you use all three together and query across them in a single command.

## Scenario

You are building an employee directory for a small company. The data lives in three structures:

| Structure | What it holds |
|:----------|:--------------|
| **Table rows** | Employee records (name, email, department, title) |
| **Graph** | One node for each employee and the reporting relationships (`REPORTS_TO`) |
| **Vectors** | Skill embeddings auto-generated from job descriptions |

By the end of this guide you will insert employees as rows, build a graph of who reports to whom, embed their skills as vectors, and run cross-structure queries that combine all three.

## Step 1: Insert Employees as Rows

Create a `company` collection and add six employees:

```bash
curl -X POST http://127.0.0.1:5000/collections/company/rows \
  -H 'content-type: application/json' \
  -d '{"fields":{"name":"Alice Chen","email":"alice@co.com","department":"Engineering","title":"VP of Engineering"}}'

curl -X POST http://127.0.0.1:5000/collections/company/rows \
  -H 'content-type: application/json' \
  -d '{"fields":{"name":"Bob Park","email":"bob@co.com","department":"Engineering","title":"Senior ML Engineer"}}'

curl -X POST http://127.0.0.1:5000/collections/company/rows \
  -H 'content-type: application/json' \
  -d '{"fields":{"name":"Carol Reyes","email":"carol@co.com","department":"Engineering","title":"Backend Engineer"}}'

curl -X POST http://127.0.0.1:5000/collections/company/rows \
  -H 'content-type: application/json' \
  -d '{"fields":{"name":"Dan Okafor","email":"dan@co.com","department":"Product","title":"Product Manager"}}'

curl -X POST http://127.0.0.1:5000/collections/company/rows \
  -H 'content-type: application/json' \
  -d '{"fields":{"name":"Eva Lund","email":"eva@co.com","department":"Engineering","title":"ML Engineer"}}'

curl -X POST http://127.0.0.1:5000/collections/company/rows \
  -H 'content-type: application/json' \
  -d '{"fields":{"name":"Frank Yao","email":"frank@co.com","department":"Engineering","title":"Staff Engineer"}}'
```

The `email` is the value that connects a row with its node in the graph below.

## Step 2: Build the Org Chart as a Graph

The graph has one node for each employee and one `REPORTS_TO` edge for each manager:

```
Alice (VP)
├── Bob (Senior ML Engineer)
│   └── Eva (ML Engineer)
├── Carol (Backend Engineer)
└── Frank (Staff Engineer)

Dan (Product Manager) ── reports to Alice
```

```sql
INSERT INTO org NODE (label, node_type, email) VALUES
  ('alice', 'employee', 'alice@co.com'),
  ('bob', 'employee', 'bob@co.com'),
  ('carol', 'employee', 'carol@co.com'),
  ('dan', 'employee', 'dan@co.com'),
  ('eva', 'employee', 'eva@co.com'),
  ('frank', 'employee', 'frank@co.com');

INSERT INTO org EDGE (label, from, to, since) VALUES
  ('REPORTS_TO', 'bob', 'alice', '2024-01'),
  ('REPORTS_TO', 'carol', 'alice', '2024-03'),
  ('REPORTS_TO', 'dan', 'alice', '2024-06'),
  ('REPORTS_TO', 'eva', 'bob', '2024-09'),
  ('REPORTS_TO', 'frank', 'alice', '2024-02');
```

## Step 3: Auto-Embed Job Descriptions

Create a `skills` collection and insert skill descriptions with automatic embedding. RedDB generates the vector from the text using the configured AI provider.

```sql
INSERT INTO skills (employee_id, description) VALUES (1, 'System architecture, distributed systems, team leadership')
  WITH AUTO EMBED (description)

INSERT INTO skills (employee_id, description) VALUES (2, 'Machine learning, deep learning, PyTorch, model training, MLOps')
  WITH AUTO EMBED (description)

INSERT INTO skills (employee_id, description) VALUES (3, 'Rust, Go, API design, microservices, PostgreSQL')
  WITH AUTO EMBED (description)

INSERT INTO skills (employee_id, description) VALUES (4, 'Product strategy, roadmapping, user research, agile')
  WITH AUTO EMBED (description)

INSERT INTO skills (employee_id, description) VALUES (5, 'Machine learning, TensorFlow, computer vision, data pipelines')
  WITH AUTO EMBED (description)

INSERT INTO skills (employee_id, description) VALUES (6, 'System design, Kubernetes, CI/CD, infrastructure as code')
  WITH AUTO EMBED (description)
```

> [!TIP]
> `WITH AUTO EMBED` requires a configured AI provider. Set one up before running these inserts:
> ```bash
> curl -X POST http://127.0.0.1:5000/ai/credentials \
>   -d '{"provider":"openai","api_key":"sk-xxx","default":true}'
> ```
> The provider must offer embeddings. Groq and Anthropic don't.

## Step 4: Cross-Structure Queries

Now that you have rows, a graph, and vectors in the same database, you can query across all of them.

### Find everyone in Engineering (table query)

```sql
SELECT * FROM company WHERE department = 'Engineering'
```

This returns Alice, Bob, Carol, Eva, and Frank as table rows.

### Find who reports to Alice (graph traversal)

```sql
GRAPH NEIGHBORHOOD 'alice' DEPTH 2 DIRECTION incoming
```

Returns Alice (depth 0), Bob, Carol, Dan and Frank (depth 1), and Eva (depth 2, through Bob).

To get only the direct reports, with their email and start date:

```sql
MATCH (a)-[r:REPORTS_TO]->(b) WHERE b.label = 'alice' RETURN a.label, a.email, r.since
```

### Find employees with ML skills (semantic search)

```sql
SEARCH SIMILAR TEXT 'machine learning expertise' COLLECTION skills LIMIT 5
```

RedDB embeds the query text automatically and returns the closest skill descriptions. Expect Bob and Eva to rank highest.

### Find everything about Alice across all structures

```sql
SEARCH CONTEXT 'alice@co.com' DEPTH 2
```

Returns Alice's table row, her node in the graph, and the people around her, up to two steps away.

### Ask a natural-language question combining all data

```sql
ASK 'who are the senior engineers that report to Alice and have ML experience?'
```

RedDB searches context across tables, graphs, and vectors, builds a structured prompt from the results, and sends it to the configured LLM. The answer cites which collections and entities it used.

## Step 5: Use a Graph Result in a Table Query

First ask the graph for the emails of the direct reports:

```sql
MATCH (a)-[r:REPORTS_TO]->(b) WHERE b.label = 'alice' RETURN a.email
```

Then use them to read the rows:

```sql
SELECT name, title FROM company
WHERE email IN ('bob@co.com', 'carol@co.com', 'dan@co.com', 'frank@co.com')
```

## What You Built

You now have a multi-model employee directory where:

- **Table rows** hold structured employee data you can filter and sort with SQL.
- **The graph** holds reporting relationships you can traverse with `GRAPH NEIGHBORHOOD`, `GRAPH SHORTEST_PATH`, and `MATCH`.
- **Vectors** capture semantic skill profiles you can search with natural language.
- **Cross-structure queries** (`SEARCH CONTEXT`, `ASK`) pull results from all three in a single request.

## Next Steps

- [Graph Analytics Guide](/guides/graph-analytics.md) — Run PageRank, community detection, and centrality on your org graph.
- [Building a Vector Search App](/guides/vector-search.md) — Dive deeper into embedding pipelines and hybrid search.
- [Search Commands Reference](/query/search-commands.md) — Full syntax for `SEARCH CONTEXT`, `ASK`, and all search variants.
