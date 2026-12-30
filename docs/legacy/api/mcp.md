# MCP (AI Agent Integration)

RedDB includes a built-in [Model Context Protocol](https://modelcontextprotocol.io/) (MCP) server that exposes more than 40 embedded tools for AI agents. This allows LLMs and agent frameworks to interact with RedDB directly.

## Starting the MCP Server

```bash
red mcp --path ./data/reddb.rdb
```

The MCP server communicates over stdio using the MCP protocol, compatible with Claude Desktop, Cursor, and other MCP clients.

To connect the same stdio MCP bridge to a remote RedDB server, provide a
connection URI and credentials:

```bash
red mcp --uri https://db.example --token "$REDDB_TOKEN"
```

Remote mode deliberately advertises only the tools implemented through the
authenticated client connection: `reddb_query`, `reddb_collections`,
`reddb_catalog`, `reddb_describe_collection`, `reddb_find_field`, and
`reddb.ask`. HTTP, gRPC, and RedWire endpoints are supported. Cluster and
WebSocket MCP client URLs are not supported yet.

Bearer tokens and API keys require a TLS URI (`https://`, `reds://`, or
`red+wss://`). HTTP Basic authentication is not supported; use a bearer token
or API key instead.

MCP sessions are read-only by default. `--allow-write` permits mutating RQL
through `reddb_query`; `--allow-admin` additionally permits administrative
statements. These client-side limits are defense in depth: the remote server
still authenticates the credential and remains authoritative for tenant,
IAM, RLS, collection policy, and query authorization.

## Available Tools

### Query & Collections

| Tool | Description |
|:-----|:------------|
| `reddb_query` | Execute a SQL or universal query (SELECT, INSERT, UPDATE, DELETE, graph) |
| `reddb_collections` | List visible collection names (legacy-compatible array contract) |
| `reddb_catalog` | List visible collections with model, schema, size, index, and attention metadata |
| `reddb_describe_collection` | Describe the visible columns and constraints of one collection |
| `reddb_find_field` | Find visible collections containing an exact field name |
| `reddb_scan` | Scan entities from a collection with pagination |
| `reddb_create_collection` | Create a new collection |
| `reddb_drop_collection` | Drop a collection |

### Entity CRUD

| Tool | Description |
|:-----|:------------|
| `reddb_insert_row` | Insert a table row |
| `reddb_insert_node` | Insert a graph node |
| `reddb_insert_edge` | Insert a graph edge between two nodes |
| `reddb_insert_vector` | Insert a vector embedding |
| `reddb_insert_document` | Insert a JSON document |
| `reddb_kv_get` | Get a value by key |
| `reddb_kv_set` | Set a key-value pair |
| `reddb_update` | Update entities matching a filter |
| `reddb_delete` | Delete an item by RedDB ID (`rid`) |

Entity and search tool results use the public item identity vocabulary: `rid`
is the RedDB ID and `kind` is the item kind such as `row`, `document`, `kv`,
`node`, `edge`, or `vector`.

### Search

| Tool | Description |
|:-----|:------------|
| `reddb.ask` | Grounded question-answering with citation markers and `sources_flat` URNs |
| `reddb_search_vector` | Similarity search by vector |
| `reddb_search_text` | Full-text search across collections |

### Graph Analytics

| Tool | Description |
|:-----|:------------|
| `reddb_graph_traverse` | BFS/DFS traversal from a source node |
| `reddb_graph_shortest_path` | Find shortest path between two nodes |
| `reddb_graph_centrality` | Compute centrality (degree, closeness, betweenness, eigenvector, pagerank) |
| `reddb_graph_community` | Detect communities (louvain, label_propagation) |
| `reddb_graph_components` | Find connected components |
| `reddb_graph_cycles` | Detect cycles |
| `reddb_graph_clustering` | Compute clustering coefficient |

### Auth

| Tool | Description |
|:-----|:------------|
| `reddb_auth_bootstrap` | Bootstrap the first admin user (local mode only; over HTTP use `POST /auth/bootstrap`) |
| `reddb_auth_create_user` | Create a new user with role |
| `reddb_auth_login` | Login and get session token |
| `reddb_auth_create_api_key` | Create a persistent API key |
| `reddb_auth_list_users` | List users and roles |

Over `POST /mcp`, these tools follow the same rules as the `/auth` routes. A
tenant's admin only reaches users of their own tenant.

### Health

| Tool | Description |
|:-----|:------------|
| `reddb_health` | Check database health and runtime stats |

## Tool Examples

### Execute a Query

```json
{
  "tool": "reddb_query",
  "arguments": {
    "sql": "SELECT * FROM users WHERE age > 21 ORDER BY name LIMIT 10"
  }
}
```

#### Parameterized Queries (recommended for user input)

Always pass user-provided values via `params` with `$1`, `$2`, … placeholders
instead of interpolating them into the SQL string. Interpolation is unsafe
and brittle; the parameterized form is type-checked and immune to injection.

```json
{
  "tool": "reddb_query",
  "arguments": {
    "sql": "SELECT * FROM users WHERE id = $1 AND name = $2",
    "params": [42, "Alice"]
  }
}
```

Vector binding for similarity search:

```json
{
  "tool": "reddb_query",
  "arguments": {
    "sql": "SEARCH SIMILAR $1 COLLECTION embeddings LIMIT 5",
    "params": [[0.12, 0.34, 0.56]]
  }
}
```

`params` accepts a JSON array of `null`, booleans, numbers, strings, and
number arrays (which bind as vectors). Indices are 1-based in SQL (`$1`)
and 0-based in the array. Arity and gap errors surface as MCP tool errors.

### Grounded ASK

Use `reddb.ask` when an agent needs an answer grounded in RedDB data. The
tool returns the canonical ASK envelope: `answer`, `sources_flat`,
`citations`, `validation`, `reasoning`, `exploratory_queries`, `final_query`,
`final_query_params`, `cache_hit`, provider/model metadata, token counts, and
`cost_usd`. Every factual claim in `answer` is expected to cite a marker
like `[^1]`; that marker maps to `sources_flat[0].urn`. The citation contract
is documented in [Grounding and citations](../guides/ask-your-database.md#grounding-and-citations)
([#392](https://github.com/reddb-io/reddb/issues/392)).

```json
{
  "tool": "reddb.ask",
  "arguments": {
    "question": "Which incident mentions passport PT-002?",
    "options": {
      "strict": true,
      "limit": 5,
      "min_score": 0.2,
      "depth": 1
    }
  }
}
```

Provider, model, determinism, and cache controls mirror the SQL ASK clauses:

```json
{
  "tool": "reddb.ask",
  "arguments": {
    "question": "Summarize source-backed escalations for FDD-12313",
    "options": {
      "using": "ollama",
      "model": "mock-ask",
      "temperature": 0,
      "seed": 42,
      "cache": { "ttl": "5m" }
    }
  }
}
```

`cache` and `"nocache": true` are mutually exclusive and mirror
`ASK ... CACHE TTL` / `NOCACHE`. MCP progressive-response streaming is not
enabled yet; `reddb.ask` returns the full non-streaming ASK response as one
tool result.

In remote mode, `reddb.ask` is rendered as the canonical `ASK` RQL statement
and sent through the same authenticated connection as `reddb_query`. It does
not create a second authorization identity: metadata discovery, retrieval,
generated read-only queries, and the final answer remain subject to the
connected user's tenant and policies.

### Discover Schema

Agents can inspect the catalog without constructing catalog queries or
interpolating identifiers:

```json
{
  "tool": "reddb_describe_collection",
  "arguments": { "collection": "travelers" }
}
```

```json
{
  "tool": "reddb_find_field",
  "arguments": { "field": "passport_number" }
}
```

Both tools use bound parameters. Their results contain only metadata visible
to the connected identity.

`reddb_catalog`, `reddb_describe_collection`, `reddb_find_field`, and
`reddb_query` come from one protocol-neutral RedDB tool registry. MCP exposes
that registry directly, while ASK projects its read-only agent profile and
executes every call under the scope captured from the asking user. The embedded
[ACP adapter](./acp.md) invokes that same ASK harness in a session protocol.
`reddb_final_query` is deliberately ASK-only
because it marks the terminal validation step of that harness, not a general
database operation.

When planner-first ASK is enabled, its bounded reasoning loop reuses the
read-only subset of this tool vocabulary internally. Metadata calls,
parameterized exploratory `reddb_query` calls, and one terminal
`reddb_final_query` share the `ASK ... STEPS n` budget. Providers receive these
as native typed tools; the last step is reserved for the final query. Every
call runs with the ASK caller's principal, tenant, current statement snapshot,
IAM, RLS, and collection
policies; the database does not give the model a separate catalog or
authorization path. Only final-query rows ground the answer. The result exposes
an auditable action trace and both exploratory and final SQL without exposing
private model chain-of-thought.

### Insert a Row

```json
{
  "tool": "reddb_insert_row",
  "arguments": {
    "collection": "users",
    "data": {
      "name": "Alice",
      "email": "alice@example.com",
      "age": 30
    }
  }
}
```

### Insert a Graph Node

```json
{
  "tool": "reddb_insert_node",
  "arguments": {
    "collection": "network",
    "label": "web-server-01",
    "node_type": "host",
    "properties": {
      "ip": "10.0.0.1",
      "datacenter": "us-east"
    }
  }
}
```

### Vector Similarity Search

```json
{
  "tool": "reddb_search_vector",
  "arguments": {
    "collection": "embeddings",
    "vector": [0.12, 0.91, 0.44, 0.33],
    "k": 5,
    "min_score": 0.7
  }
}
```

### Graph Traversal

```json
{
  "tool": "reddb_graph_traverse",
  "arguments": {
    "source": "web-server-01",
    "direction": "outgoing",
    "max_depth": 3,
    "strategy": "bfs"
  }
}
```

### Find Shortest Path

```json
{
  "tool": "reddb_graph_shortest_path",
  "arguments": {
    "source": "alice",
    "target": "charlie",
    "algorithm": "dijkstra"
  }
}
```

### Community Detection

```json
{
  "tool": "reddb_graph_community",
  "arguments": {
    "algorithm": "louvain",
    "max_iterations": 100
  }
}
```

## Recommended `.mcp.json`

Use one env-driven connection knob so committed config never contains remote
credentials:

```json
{
  "mcpServers": {
    "reddb": {
      "command": "npx",
      "args": ["-y", "@reddb-io/mcp"],
      "env": {
        "REDDB_MCP_URI": "${REDDB_MCP_URI:-memory://}"
      }
    }
  }
}
```

`memory://` starts an embedded ephemeral engine by default. For file-backed or
remote operation, export `REDDB_MCP_URI` in the host environment, for example:

```bash
export REDDB_MCP_URI='file:///var/lib/reddb/agent.rdb'
export REDDB_MCP_URI='reds://user:password@db.example:5050'
```

> [!TIP]
> Embedded `memory://` and `file://` modes run inside the `red` process. Remote
> credentials stay in the host environment and are not written to `.mcp.json`.
> Remote calls execute as that credential; MCP does not elevate the caller or
> bypass server-side tenant, IAM, RLS, or collection policies.
