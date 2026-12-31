# Search Commands

RedDB supports vector, text, hybrid, multimodal, and indexed lookup commands within the query engine.

Use positional parameters for supported runtime values, especially vectors and limits:

```ts
const sql = "SEARCH SIMILAR $1 COLLECTION embeddings LIMIT $2 MIN_SCORE $3";
const params = [new Float32Array([0.12, 0.91, 0.44]), 5, 0.7];
const rows = await db.query(sql, params);
```

The parameterized-query design is tracked in
[ADR #352](https://github.com/reddb-io/reddb/issues/352).

## SEARCH SIMILAR

Find vectors similar to a query vector:

```sql
SEARCH SIMILAR $1 COLLECTION embeddings LIMIT $2 MIN_SCORE $3
```

If you are using the canonical vector-query form inside `/query`, the equivalent syntax is:

```sql
VECTOR SEARCH embeddings SIMILAR TO [0.12, 0.91, 0.44] LIMIT 5
```

You can also reuse a stored vector directly as the query source:

```sql
VECTOR SEARCH embeddings SIMILAR TO (embeddings, 42) LIMIT 5
```

Or derive the query vector from another query. The first subquery row is used,
and it must resolve to a vector value, vector reference, or vector item `rid`:

```sql
VECTOR SEARCH embeddings
SIMILAR TO (VECTOR SEARCH seed_embeddings SIMILAR TO 'remote code execution' LIMIT 1)
LIMIT 5
```

### Parameters

| Parameter | Required | Description |
|:----------|:---------|:------------|
| Vector | Yes | Query vector as array of floats, or `$N` placeholder |
| `COLLECTION col` | Yes | Collection to search |
| `LIMIT n` | No | Number of results (default 10); also accepts `$N` |
| `MIN_SCORE f` | No | Minimum similarity threshold; also accepts `$N` |
| `USING provider` | No | Embedding provider for `TEXT` form |

### Semantic Search (Text-Based Similarity)

Instead of providing a raw vector, you can pass a text string. RedDB generates the embedding automatically and runs the similarity search against the target collection.

```sql
-- Search by text (embedding generated automatically)
SEARCH SIMILAR TEXT $1 COLLECTION logs LIMIT $2
SEARCH SIMILAR TEXT $1 COLLECTION cves LIMIT $2 USING openai

-- Specify provider
SEARCH SIMILAR TEXT $1 COLLECTION events USING openrouter
SEARCH SIMILAR TEXT $1 COLLECTION logs USING ollama
```

The same semantic lookup is also available in vector-query form:

```sql
VECTOR SEARCH logs SIMILAR TO 'suspicious login attempt' LIMIT 10
VECTOR SEARCH cves SIMILAR TO 'remote code execution' LIMIT 5
```

| Parameter | Required | Description |
|:----------|:---------|:------------|
| `TEXT 'query'` | Yes | Natural-language query to embed |
| `COLLECTION col` | Yes | Collection to search |
| `LIMIT n` | No | Number of results (default 10) |
| `USING provider` | No | A provider with embeddings, such as `openai`, `ollama`, `openrouter`, `together` or `huggingface`. `groq` and `anthropic` have none |

> [!TIP]
> `VECTOR SEARCH ... SIMILAR TO 'text'` uses the runtime's configured default embedding provider
> and model. Use `SEARCH SIMILAR TEXT ... USING provider` when you want to choose the provider
> explicitly in the query itself.

## SEARCH TEXT

Full-text search across collections:

```sql
SEARCH TEXT 'machine learning basics' IN docs LIMIT $1
```

It searches the text columns of tables, the text in documents and JSON columns at
any depth, the text of vectors, and the labels and text properties of graphs. Without
a context index, it reads every row of the collections in `IN`, so it takes longer on
large ones. For tables created with `WITH (context_index = true)` or
`WITH CONTEXT INDEX ON (...)`, RedDB uses an inverted index (persisted on disk across
checkpoints and restarts on paged databases) so cold `SEARCH TEXT` queries avoid a
full-table scan while preserving MVCC visibility, RLS and column masking. Up to
v1.62.26, it doesn't look inside documents and JSON columns.

A word also matches inside a longer one: `learn` finds `learning`.

### With Fuzzy Matching

```sql
SEARCH TEXT 'machne lerning' IN docs LIMIT $1 FUZZY
```

With `FUZZY`, a word may have wrong, missing or extra letters: one in a word of 4 to 7
letters, two in a longer one, none in a shorter one. Rows with the words exactly as you
wrote them come before those with similar words. The search takes longer. Up to v1.62.26,
`FUZZY` has no effect here.

## SEARCH HYBRID

Combine text and vector search:

```sql
SEARCH HYBRID TEXT 'neural networks' VECTOR [0.15, 0.89, 0.40] IN docs LIMIT $1
```

## SEARCH IVF

> [!NOTE]
> `SEARCH IVF` is **not** a recognised SQL form today — the parser does not accept
> the `SEARCH IVF [...] IN ... K ... PROBES ...` grammar. The IVF index itself is
> live and can be exercised through the runtime / HTTP search endpoints; when an
> IVF index exists on the target collection, `SEARCH SIMILAR` and `VECTOR SEARCH`
> use it automatically. Track [#465](https://github.com/reddb-io/reddb/issues/465)
> for the dedicated SQL grammar.

## SEARCH MULTIMODAL

Global key lookup that spans every data model — tables, documents,
key-values, vectors, and graphs — in a single call:

```sql
SEARCH MULTIMODAL 'passport: AB1234567' COLLECTION people LIMIT $1
```

## SEARCH INDEX

Structured lookup via a declared global index:

```sql
SEARCH INDEX passport VALUE 'AB1234567' COLLECTION people LIMIT $1
```

By default, the whole value that you search must match. With `FUZZY`, one of its words is
enough, and rows with more of the words come first. Here `FUZZY` doesn't find misspelled words:

```sql
SEARCH INDEX author VALUE 'Ana Silva' LIMIT $1 FUZZY
```

## SEARCH CONTEXT

Unified context search across **all** data structures — tables, graphs, vectors, documents, and key-values — in a single command. SEARCH CONTEXT uses a 3-tier strategy (field-value index, token index, then global scan), automatically expands results via graph traversal and cross-references, groups results by structure type, and returns connections between found entities.

```sql
SEARCH CONTEXT '<query>' [FIELD <field>] [COLLECTION <col>] [DEPTH <n>] [LIMIT $1]
```

### Parameters

| Parameter | Required | Description |
|:----------|:---------|:------------|
| `query` | Yes | Search term — passport, IP, name, ID, or any value |
| `FIELD field` | No | Target a specific field for indexed lookup |
| `COLLECTION col` | No | Scope the search to a specific collection |
| `DEPTH n` | No | Graph traversal depth (default 1, max 3) |
| `LIMIT n` | No | Maximum results per structure type (default 25) |

### Examples

Search across everything with a passport:

```sql
SEARCH CONTEXT 'AB1234567'
```

Narrow to a specific indexed field:

```sql
SEARCH CONTEXT 'AB1234567' FIELD passport
```

Scope to a collection with deeper graph expansion:

```sql
SEARCH CONTEXT 'Alice' COLLECTION customers DEPTH 2 LIMIT $1
```

### Response Shape

Results are grouped by structure type. The response includes a `connections` list linking related entities and a `summary` with hit counts:

```json
{
  "ok": true,
  "tables": [ /* matching table rows */ ],
  "graph": {
    "nodes": [ /* matching graph nodes */ ],
    "edges": [ /* edges connecting found nodes */ ]
  },
  "vectors": [ /* matching vector entries */ ],
  "documents": [ /* matching documents */ ],
  "key_values": [ /* matching key-value pairs */ ],
  "connections": [
    { "from_rid": 42, "to_rid": 17, "rel": "KNOWS" }
  ],
  "summary": {
    "total_hits": 12,
    "tables": 3,
    "graph_nodes": 4,
    "graph_edges": 2,
    "vectors": 1,
    "documents": 1,
    "key_values": 1
  }
}
```

### Response Structure

Each field in the response carries a specific role:

| Field | Type | Description |
|:------|:-----|:------------|
| `tables` | array | Table rows that matched the query. Each entry contains the row fields, `rid`, collection name, relevance score, and how it was discovered (indexed lookup, global scan, or graph traversal). |
| `graph.nodes` | array | Graph nodes found during the search or added during graph expansion. Includes node label, type, properties, and the collection they belong to. |
| `graph.edges` | array | Edges that connect found nodes. Each edge carries its label (e.g. `REPORTS_TO`), `from_rid`, `to_rid`, weight, and any edge properties. |
| `vectors` | array | Vector entries whose content or metadata matched the query. Includes the similarity score when discovered via vector search. |
| `documents` | array | Document entities that matched by content or metadata fields. |
| `key_values` | array | Key-value pairs where the key or value matched the search term. |
| `connections` | array | Links between found items across structures. Each connection has `from_rid`, `to_rid`, a `connection_type` (`CrossRef`, `GraphEdge`, or `VectorSimilarity`), and a `weight` indicating relevance. |
| `summary` | object | Aggregated hit counts and execution metadata. Contains `total_entities`, `direct_matches`, `expanded_via_graph`, `expanded_via_cross_refs`, `expanded_via_vector_query`, `collections_searched`, `execution_time_us`, `tiers_used` (which search tiers fired: `index`, `token`, `scan`), and `entities_reindexed`. |

> [!TIP]
> The `summary.tiers_used` array tells you which search strategies contributed results. A result found via `index` is the fastest path; `scan` means RedDB fell through to a global scan. Use `FIELD` to target an indexed field and avoid full scans on large datasets.

## ASK

Ask natural-language questions against your data. RedDB retrieves relevant
context from all collections and generates an answer with inline `[^N]`
citations. Markers map to the flat `sources_flat` array by position and carry
stable URNs for UI deep-links. See
[Grounding and citations](../guides/ask-your-database.md#grounding-and-citations)
for the grounding contract.

> [!IMPORTANT]
> Ordinary `ASK` uses the planner by default. It can discover visible collections
> and columns even when retrieval finds no matching names. Set `ai.ask.planner`
> to `false` in `red.config` to use retrieval-only ASK.
> `ASK ... PLAN` always runs the planner explicitly without executing or
> synthesizing. With the gate on, a factual question generates a read-only RQL
> candidate that **auto-executes by default** under the caller's scope. Before
> the final query, the planner may spend its bounded `STEPS` budget on
> `reddb_catalog`, `reddb_describe_collection`, or `reddb_find_field`. A
> bounded `reddb_query` in `explore` phase may also guide planning. The last
> step is reserved for the parameterized `final` query. A candidate that is
> not read-only is never executed under any flag.
>
> The `EXECUTE` and `AS RQL` clauses were **removed** (clean break, no
> deprecation window). `EXECUTE` is gone because read-only candidates now
> auto-execute; `AS RQL` is replaced by `PLAN`. Both dead clauses reject with
> a didactic parse error that names `PLAN`.

```sql
ASK 'what happened on host 10.0.0.1?' USING groq
ASK 'summarize all vulnerabilities' USING anthropic MODEL 'claude-sonnet-4-20250514'
ASK 'list all users with admin access' USING ollama MODEL 'llama3'
```

### Parameters

| Parameter | Required | Description |
|:----------|:---------|:------------|
| `'question'` | Yes | Natural-language question |
| `USING provider` | No | LLM provider (`openai`, `groq`, `ollama`, `anthropic`, etc.) |
| `MODEL 'name'` | No | Specific model to use (provider-dependent) |
| `DEPTH n` | No | Graph traversal depth for context retrieval: 1 by default, at most 3 |
| `LIMIT n` | No | Maximum context results per structure type |
| `MIN_SCORE x` | No | Minimum retrieval score before fusion |
| `COLLECTION col` | No | Scope context retrieval to a specific collection |
| `STRICT ON\|OFF` | No | Strict citation validation, on by default |
| `STREAM` | No | HTTP/SSE token stream; transports without SSE return non-streaming rows |
| `CACHE TTL '5m'` | No | Cache this answer for the supplied TTL |
| `NOCACHE` | No | Bypass the global ASK cache default |
| `PLAN` | No | Return the first typed action (metadata tool or candidate query) without executing it and without synthesis |
| `EFFORT level` | No | Request a named plan budget of `LOW` (1), `MEDIUM` (2), `HIGH` (3), `XHIGH` (5) or `XXHIGH` (7) steps |
| `STEPS n` | No | Per-query plan-step budget, clamped to `ai.ask.max_plan_steps` in `red.config` |
| `BUDGET usd` | No | Limit estimated model spending for this turn in USD, with up to six decimal places |

Use either `EFFORT` or `STEPS` on a question. Both override `ai.ask.effort`.
Without a recognized default, the planner uses the server ceiling,
`ai.ask.max_plan_steps` (3 by default). That ceiling applies to every level.
For example, `XXHIGH` can use all seven steps only when the ceiling is at least 7.

Each retrieval refinement, metadata lookup, exploratory query, final query
or additional evidence read costs one step. Planning reserves a step for
the final query. The planner can finish early. A single model response may
propose several evidence reads, and synthesis uses a separate model call.
The level controls the plan budget independently of provider reasoning settings.
Factual answers report the effective limit in `reasoning.max_plan_steps` and
the actual count in `reasoning.executed_steps`.

### Limit estimated spending

```sql
ASK 'Why did revenue drop last month?' EFFORT HIGH BUDGET 0.01;
```

This asks for up to three plan steps and sets a separate one-cent ceiling.
`BUDGET` also works alone or with `STEPS`. Each new turn starts with a fresh
balance. Omitting the clause keeps the existing behavior. Tenant daily caps
and all server limits still apply.

RedDB reserves the estimated input cost and limits the model's output tokens
to what remains. Planning (including `PLAN` and planner-enabled `EXPLAIN`),
synthesis, citation retries, provider failover and evidence review share the
balance. A failed request keeps its reservation. If the provider omits usage,
the missing counts retain their estimates. Automatic transport retries are off
for budgeted turns. Retrieval uses local keyword extraction and skips remote
embeddings and model-based entity extraction.

An unaffordable mandatory call returns a `budget_usd` quota error. An optional
review can stop early and keep the cited draft. `BUDGET 0` permits a cache hit
when no planning call is needed. Successful budgeted rows include `budget_usd`
and `budget_used_usd` for the whole turn. The existing `cost_usd` field keeps
its previous scope.

The default estimate is $1 per million tokens in either direction. Configure
[`ai.ask.pricing`](../getting-started/configuration.md#ask-budget-prices)
to use model-specific rates. Tokenization, provider fees and reported usage
can differ from the estimate. If reported usage exceeds the balance, RedDB
stops further calls. Use a provider-side spending limit for a billing guarantee.

> [!NOTE]
> `EXECUTE` and `AS RQL` were removed (ADR 0068, #1751). Read-only candidates
> auto-execute by default; use `PLAN` to inspect the generated query without
> running it. The removed clauses reject with a didactic parse error.

### Examples

```sql
-- Reserve the sole step for a direct answer
ASK 'What is the status of order 812?' EFFORT LOW

-- Allow more discovery and evidence reads within the server ceiling
ASK 'Why did production fall in May?' EFFORT XXHIGH

-- Compare all visible user collections by their authorized row counts
ASK 'Qual collection tem a maior quantidade de linhas?'

-- Basic question using a specific provider
ASK 'who owns passport AB1234567?' USING groq

-- Specify model and depth
ASK 'summarize all vulnerabilities' USING anthropic MODEL 'claude-sonnet-4-20250514' DEPTH 2

-- Scope to a collection with a result limit
ASK 'what changed today?' COLLECTION audit_logs LIMIT 50

-- Inspect the routed intent + generated query without executing it
ASK 'who owns passport FDD-12313?' PLAN

-- Predict cost/behavior: intent + retrieval/provider/cost plan, no synthesis
EXPLAIN ASK 'who owns passport FDD-12313?'

-- All optional clauses combined
ASK 'explain the network topology' USING ollama MODEL 'llama3' STRICT ON CACHE TTL '5m' DEPTH 3 LIMIT 100 COLLECTION network
```

> [!TIP]
> `ASK` performs a context search behind the scenes, so it benefits from the same indexes and graph traversals used by `SEARCH CONTEXT`.

### How ASK Works

ASK executes a retrieval-then-synthesis pipeline:

1. **Grounded Retrieval** — `AskPipeline` extracts tokens, matches schema vocabulary, searches text/vector/graph surfaces scoped to visible collections, and filters literal values before any LLM call.

2. **Build LLM Context** — Serializes the search results into a structured prompt. Includes:
   - Database schema (collection names and entity counts)
   - Matched entities grouped by type
   - Graph edges and cross-references between found entities

3. **LLM Synthesis** — Sends the context + your question to the configured AI provider. The LLM generates a natural-language answer with inline `[^N]` markers, and RedDB validates those markers against `sources_flat`.

When `ai.ask.planner` in `red.config` is enabled, a **factual** question enters a
bounded tool loop. It can inspect the visible catalog, describe a collection,
find an exact field name, or execute a bounded parameterized exploratory query
with `reddb_query` before producing one final read-only RQL query with
`reddb_final_query`. Every tool call consumes one
`STEPS` unit, and the loop reserves its last unit for the final query. If the
parser rejects the final query, the planner gets the parser's error and one new
try, which consumes no `STEPS` unit. SQL uses
`$N` placeholders with typed `params`; observations are bounded and treated as
untrusted data. Every call is re-validated through the production parser and
executes with the tenant, structured principal, role, visible collections,
snapshot, IAM, RLS, and collection policies captured from the ASK caller.

Exploratory rows may guide planning but never support the answer. Only final-
query rows become `sources_flat` and ground the natural-language answer and
citations. The factual result also returns `exploratory_queries`, `final_query`,
`final_query_params`, and an auditable `reasoning` action trace. That trace
contains tool purposes and bounded observation summaries, not private model
chain-of-thought.
To inspect that candidate without running it, add `PLAN`:

```sql
ASK 'who owns passport FDD-12313?' PLAN
```

`ASK ... PLAN` returns one row with the routed `intent` and either a metadata
`tool` plus `tool_arguments`, or the `candidate_query`, `candidate_type`, and
`mutating` flag — **no execution, no synthesis**.
A missing `FROM` means the universal source `any`, so the eventual query
searches eligible collections and applies the `WHERE` filter itself.

To predict cost and behavior without even the planner's synthesis step, use
`EXPLAIN ASK` — it returns the retrieval/provider/determinism/cost `plan`
alongside the routed `intent` and `candidate_query`, running at most the
planner call.

If no provider is configured, ASK returns an error. Configure one with:

```bash
curl -X POST http://127.0.0.1:5000/ai/credentials \
  -H 'content-type: application/json' \
  -d '{"provider":"groq","api_key":"gsk_xxx","default":true}'
```

> [!NOTE]
> ASK always searches ALL collections unless you specify `COLLECTION`. To limit scope:
> ```sql
> ASK 'question' COLLECTION incidents DEPTH 1 LIMIT 10
> ```

## SET CONFIG / SHOW CONFIG

Manage runtime configuration directly from the query engine. Most changes take effect without a restart.

### SET CONFIG

```sql
-- Set a config value
SET CONFIG ai.default.provider = 'groq';
SET CONFIG ai.default.model = 'llama-3.3-70b-versatile';
SET CONFIG control_events.retention = '30d';
```

### SHOW CONFIG

```sql
-- Show all config
SHOW CONFIG

-- Show config subtree
SHOW CONFIG ai
SHOW CONFIG control_events
SHOW CONFIG backup
```

### Parameters

| Parameter | Required | Description |
|:----------|:---------|:------------|
| `key` | Yes (SET) | Dot-notation content key in `red.config` (e.g. `ai.default.provider`) |
| `value` | Yes (SET) | Value to set (string, integer, float, or boolean) |
| `prefix` | No (SHOW) | Filter by key prefix; omit to show all keys |

> [!TIP]
> These commands are equivalent to the `GET /config/{key}`, `PUT /config/{key}`, and `GET /config` HTTP endpoints. See [Configuration](/getting-started/configuration.md) for the full list of available keys.

## Via HTTP

### Similarity Search

```bash
curl -X POST http://127.0.0.1:5000/collections/docs/similar \
  -H 'content-type: application/json' \
  -d '{
    "vector": [0.12, 0.91, 0.44],
    "k": 5,
    "min_score": 0.7
  }'
```

### Text Search

```bash
curl -X POST http://127.0.0.1:5000/text/search \
  -H 'content-type: application/json' \
  -d '{
    "query": "machine learning",
    "collections": ["docs"],
    "fields": ["title", "author.name"],
    "limit": 10,
    "fuzzy": true
  }'
```

`fields` limits the search to the text of these columns, properties or paths in documents.
Without it, the search covers all of them. A name that none of the searched rows has is an
error. Up to v1.62.26, `fields` has no effect.

### Hybrid Search

```bash
curl -X POST http://127.0.0.1:5000/hybrid/search \
  -H 'content-type: application/json' \
  -d '{
    "collections": ["docs"],
    "vector": [0.12, 0.91, 0.44],
    "query": "neural networks",
    "k": 10
  }'
```

### Multimodal Search

```bash
curl -X POST http://127.0.0.1:5000/multimodal/search \
  -H 'content-type: application/json' \
  -d '{
    "query": "passport: AB1234567",
    "collections": ["people", "documents", "graph", "vectors"],
    "limit": 20
  }'
```

You can also send `"key"` instead of `"query"` in the payload.

### Unified Search (single box)

```bash
curl -X POST http://127.0.0.1:5000/search \
  -H 'content-type: application/json' \
  -d '{
    "mode": "index",
    "lookup": {
      "index": "passport",
      "value": "AB1234567",
      "exact": true
    },
    "limit": 20
  }'
```

`mode` aceita `auto`, `index`, `multimodal` ou `hybrid`.

### Context Search

```bash
curl -X POST http://127.0.0.1:5000/context \
  -H 'content-type: application/json' \
  -d '{
    "query": "AB1234567",
    "field": "passport"
  }'
```

You can also pass `collection`, `depth`, and `limit` in the JSON body.

## Response Format

Search results include similarity scores:

```json
{
  "ok": true,
  "results": [
    {
      "rid": 42,
      "collection": "docs",
      "kind": "vector",
      "score": 0.956,
      "content": "Introduction to neural network architectures",
      "metadata": {"topic": "deep-learning"}
    },
    {
      "rid": 17,
      "collection": "docs",
      "kind": "vector",
      "score": 0.891,
      "content": "Machine learning fundamentals and applications"
    }
  ]
}
```

> [!TIP]
> Vector search works across all vector index types (Flat, HNSW, IVF, PQ). The engine automatically selects the best available index.
