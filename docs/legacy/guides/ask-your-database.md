# Ask Your Database — Complete AI Workflow

**What you'll build**: A security incident database where you can ask questions in natural language and get answers backed by evidence. By the end of this tutorial, you will insert incident records, search them by context, run semantic similarity queries, and ask the database plain-English questions that return grounded, source-cited answers.

**What you'll learn**:
- Configuring an AI provider (environment variable or vault)
- Creating tables with context indexes
- Auto-embedding text fields on insert
- Searching by context across every data model
- Semantic similarity search without managing vectors yourself
- Asking natural-language questions with the `ASK` command
- Polling real-time changes via CDC

**Time estimate**: 10 minutes

**Prerequisites**:
- [ ] RedDB installed ([installation guide](/getting-started/installation.md))
- [ ] An API key from at least one AI provider (Groq, OpenAI, Anthropic, etc.) &mdash; [Groq is free](https://console.groq.com)
- [ ] For steps 5 and 7, a provider with embeddings. Groq and Anthropic have none. The examples use OpenAI; Ollama works on your own computer
- [ ] `curl` available in your terminal

---

## Step 1: Start RedDB

Create a fresh database for this tutorial. The `--http-bind` flag starts the HTTP server on the given address.

```bash
red server --path ./data/incidents.rdb --http-bind 127.0.0.1:5000
```

Verify the server is running:

```bash
curl -s http://127.0.0.1:5000/health
```

You should see:

```json
{"ok":true}
```

---

## Step 2: Configure Your AI Provider

RedDB needs an API key to call an LLM. You have two options.

### Option A: Environment variable (simplest)

Export the key before starting the server. Replace `gsk_your_key_here` with your actual Groq key.

```bash
export REDDB_GROQ_API_KEY=gsk_your_key_here
```

Then restart the server so it picks up the variable. If you prefer a different provider, the naming convention is `REDDB_{PROVIDER}_API_KEY` (e.g., `REDDB_OPENAI_API_KEY`, `REDDB_ANTHROPIC_API_KEY`).

### Option B: Store in the RedDB vault (persisted)

Store the key inside RedDB itself. The credential is encrypted in `red.vault`; only
non-secret provider settings are stored as bare content keys in `red.config`.

This needs a server with a [vault](../security/vault.md). If it requires a login, send the
request as an administrator.

```bash
curl -X POST http://127.0.0.1:5000/ai/credentials \
  -H 'content-type: application/json' \
  -d '{
    "provider": "groq",
    "api_key": "gsk_your_key_here",
    "default": true,
    "model": "llama-3.3-70b-versatile"
  }'
```

The `"default": true` flag tells RedDB to use Groq whenever you omit `USING` from a query.

> [!NOTE]
> When both are set, the **vault wins**: key resolution prefers the encrypted
> vault and treats the `REDDB_{PROVIDER}_API_KEY` env vars as a bootstrap
> fallback. See [AI providers → Vault credentials](ai-providers.md#vault-credentials).

### Verify configuration

```bash
curl -s http://127.0.0.1:5000/config/ai.default
```

Expected response:

```json
{
  "ok": true,
  "key": "ai.default",
  "value": {
    "provider": "groq",
    "model": "llama-3.3-70b-versatile"
  }
}
```

---

## Step 3: Create the Incidents Table

Create a table with a context index on `host` and `severity`. The context index lets RedDB find related data across all data models when you search by those fields.

```bash
curl -X POST http://127.0.0.1:5000/query \
  -H 'content-type: application/json' \
  -d '{"query": "CREATE TABLE incidents (title TEXT, severity TEXT, host TEXT, description TEXT) WITH TTL 90 d WITH CONTEXT INDEX ON (host, severity)"}'
```

Expected response:

```json
{"ok":true,"message":"table created","table":"incidents"}
```

---

## Step 4: Insert Sample Incidents

Populate the table with realistic security incidents. Each `curl` command is self-contained and copy-pasteable.

**Incident 1 — SSH Brute Force**

```bash
curl -X POST http://127.0.0.1:5000/collections/incidents/rows \
  -H 'content-type: application/json' \
  -d '{
    "fields": {
      "title": "SSH Brute Force",
      "severity": "high",
      "host": "10.0.0.5",
      "description": "Multiple failed SSH login attempts from 192.168.1.100. 500 attempts in 5 minutes targeting root account."
    }
  }'
```

**Incident 2 — Malware Detected**

```bash
curl -X POST http://127.0.0.1:5000/collections/incidents/rows \
  -H 'content-type: application/json' \
  -d '{
    "fields": {
      "title": "Malware Detected",
      "severity": "critical",
      "host": "10.0.0.5",
      "description": "Trojan.GenericKD detected in /tmp/payload.exe by endpoint agent. Process attempted outbound connection to 203.0.113.50:4444."
    }
  }'
```

**Incident 3 — Privilege Escalation**

```bash
curl -X POST http://127.0.0.1:5000/collections/incidents/rows \
  -H 'content-type: application/json' \
  -d '{
    "fields": {
      "title": "Privilege Escalation",
      "severity": "critical",
      "host": "10.0.0.12",
      "description": "User jdoe escalated to root via sudo exploit CVE-2023-22809. Unauthorized crontab entry created."
    }
  }'
```

**Incident 4 — Port Scan Detected**

```bash
curl -X POST http://127.0.0.1:5000/collections/incidents/rows \
  -H 'content-type: application/json' \
  -d '{
    "fields": {
      "title": "Port Scan Detected",
      "severity": "medium",
      "host": "10.0.0.20",
      "description": "Nmap SYN scan detected from 192.168.1.55 targeting ports 1-1024 on host 10.0.0.20. 47 open ports identified."
    }
  }'
```

**Incident 5 — Data Exfiltration Attempt**

```bash
curl -X POST http://127.0.0.1:5000/collections/incidents/rows \
  -H 'content-type: application/json' \
  -d '{
    "fields": {
      "title": "Data Exfiltration Attempt",
      "severity": "critical",
      "host": "10.0.0.5",
      "description": "Unusual outbound traffic spike detected. 2.3 GB transferred to external IP 198.51.100.77 over DNS tunnel in 30 minutes."
    }
  }'
```

Verify the data is in:

```bash
curl -X POST http://127.0.0.1:5000/query \
  -H 'content-type: application/json' \
  -d '{"query": "SELECT title, severity, host FROM incidents"}'
```

Expected output (5 rows):

```json
{
  "ok": true,
  "columns": ["title", "severity", "host"],
  "rows": [
    ["SSH Brute Force", "high", "10.0.0.5"],
    ["Malware Detected", "critical", "10.0.0.5"],
    ["Privilege Escalation", "critical", "10.0.0.12"],
    ["Port Scan Detected", "medium", "10.0.0.20"],
    ["Data Exfiltration Attempt", "critical", "10.0.0.5"]
  ],
  "count": 5
}
```

---

## Step 5: Auto-Embed Descriptions for Semantic Search

Steps 5 and 7 need a provider with embeddings. For OpenAI, set `REDDB_OPENAI_API_KEY` before you start the server, in addition to the Groq key.

Use `WITH AUTO EMBED` to insert a record and simultaneously generate a vector embedding for the `description` field. RedDB calls your AI provider, stores the embedding, and links it to the row automatically.

```bash
curl -X POST http://127.0.0.1:5000/query \
  -H 'content-type: application/json' \
  -d '{"query": "INSERT INTO incidents (title, severity, host, description) VALUES ('\''Ransomware Encryption'\'', '\''critical'\'', '\''10.0.0.12'\'', '\''BitLocker encryption triggered on all NTFS volumes. Ransom note dropped at C:\\README_DECRYPT.txt. Kill chain matches LockBit 3.0 playbook.'\'') WITH AUTO EMBED (description) USING openai"}'
```

This single command does three things:

1. Inserts the row into the `incidents` table
2. Calls the OpenAI embedding API with the `description` text
3. Stores the resulting vector in the `incidents` vector index

> **Tip**: You can use `WITH AUTO EMBED` on every insert. For bulk historical data, the `/ai/embeddings` endpoint with `source_query` mode is more efficient. See the [HTTP API docs](/api/http.md#embeddings).

> [!TIP]
> To embed **every** write to a collection without restating `WITH AUTO EMBED`,
> declare an [`EMBED` policy](../query/ai-policy.md) on the collection. Writes
> then commit immediately and are embedded asynchronously over CDC; rows are
> `pending` (excluded from vector search) until their vector is attached.

---

## Step 6: Search by Context

Context search finds everything related to a value across all data models &mdash; tables, graphs, vectors, documents, and key-values &mdash; in a single request.

Find all incidents related to host `10.0.0.5`:

```bash
curl -X POST http://127.0.0.1:5000/context \
  -H 'content-type: application/json' \
  -d '{
    "query": "10.0.0.5",
    "field": "host"
  }'
```

Expected response (abbreviated):

```json
{
  "ok": true,
  "tables": [
    {
      "rid": 1,
      "collection": "incidents",
      "kind": "row",
      "title": "SSH Brute Force",
      "severity": "high",
      "host": "10.0.0.5",
      "description": "Multiple failed SSH login attempts from 192.168.1.100..."
    },
    {
      "rid": 2,
      "collection": "incidents",
      "kind": "row",
      "title": "Malware Detected",
      "severity": "critical",
      "host": "10.0.0.5",
      "description": "Trojan.GenericKD detected in /tmp/payload.exe..."
    },
    {
      "rid": 5,
      "collection": "incidents",
      "kind": "row",
      "title": "Data Exfiltration Attempt",
      "severity": "critical",
      "host": "10.0.0.5",
      "description": "Unusual outbound traffic spike detected..."
    }
  ],
  "graph": { "nodes": [], "edges": [] },
  "vectors": [],
  "documents": [],
  "key_values": [],
  "connections": [],
  "summary": {
    "total_hits": 3,
    "tables": 3,
    "graph_nodes": 0,
    "graph_edges": 0,
    "vectors": 0,
    "documents": 0,
    "key_values": 0
  }
}
```

Three incidents share host `10.0.0.5`. The context search found them all through the context index on the `host` field. If you had graph edges or documents referencing that IP, they would appear here too.

Or use SQL directly:

```sql
SEARCH CONTEXT '10.0.0.5' FIELD host DEPTH 2 LIMIT 50
```

---

## Step 7: Semantic Search

Semantic search finds records by meaning, not exact keywords. Search for "unauthorized access attempt" &mdash; even though no record contains that exact phrase.

```bash
curl -X POST http://127.0.0.1:5000/query \
  -H 'content-type: application/json' \
  -d '{"query": "SEARCH SIMILAR TEXT '\''unauthorized access attempt'\'' COLLECTION incidents LIMIT 5 USING openai"}'
```

Expected response:

```json
{
  "ok": true,
  "results": [
    {
      "rid": 1,
      "collection": "incidents",
      "kind": "vector",
      "score": 0.87,
      "content": "Multiple failed SSH login attempts from 192.168.1.100. 500 attempts in 5 minutes targeting root account."
    },
    {
      "rid": 3,
      "collection": "incidents",
      "kind": "vector",
      "score": 0.82,
      "content": "User jdoe escalated to root via sudo exploit CVE-2023-22809. Unauthorized crontab entry created."
    }
  ]
}
```

The SSH brute force and privilege escalation incidents matched, even though neither contains the words "unauthorized access attempt." The embedding model understood the semantic relationship. Scores are approximate and depend on the provider and model.

---

## Step 8: Ask a Question

Factual `ASK` questions can inspect the caller's catalog and run a read-only query. The answer cites the rows from the final query.

### Via HTTP

```bash
curl -X POST http://127.0.0.1:5000/ai/ask \
  -H 'content-type: application/json' \
  -d '{
    "question": "What happened on host 10.0.0.5 and how severe is it?",
    "provider": "groq",
    "model": "llama-3.3-70b-versatile"
  }'
```

The HTTP response includes `sources_flat` for citations and `final_query` for
factual answers. The `sources` object carries the retrieval context. Requests
with an explicit `field` or `collections` filter use the scoped retrieval path.

Expected response:

```json
{
  "ok": true,
  "answer": "Host 10.0.0.5 experienced SSH brute force activity[^1], then a malware callback to 203.0.113.50:4444[^2], followed by DNS-tunnel exfiltration of 2.3 GB[^3]. Treat it as critical and isolate the host before forensic collection.",
  "sources_flat": [
    {
      "kind": "table",
      "urn": "reddb:incidents/1",
      "content": "{\"title\":\"SSH Brute Force\",\"host\":\"10.0.0.5\",\"severity\":\"high\"}",
      "score": 0.93
    },
    {
      "kind": "table",
      "urn": "reddb:incidents/2",
      "content": "{\"title\":\"Malware Detected\",\"host\":\"10.0.0.5\",\"severity\":\"critical\"}",
      "score": 0.91
    },
    {
      "kind": "table",
      "urn": "reddb:incidents/3",
      "content": "{\"title\":\"Data Exfiltration Attempt\",\"host\":\"10.0.0.5\",\"severity\":\"critical\"}",
      "score": 0.9
    }
  ],
  "citations": [
    { "marker": 1, "span": [45, 49], "urn": "reddb:incidents/1" },
    { "marker": 2, "span": [97, 101], "urn": "reddb:incidents/2" },
    { "marker": 3, "span": [146, 150], "urn": "reddb:incidents/3" }
  ],
  "validation": { "ok": true, "warnings": [], "errors": [] },
  "cache_hit": false,
  "provider": "groq",
  "model": "llama-3.3-70b-versatile",
  "prompt_tokens": 1847,
  "completion_tokens": 42,
  "cost_usd": 0.0042,
  "mode": "strict",
  "retry_count": 0
}
```

The response contains:

| Field | Description |
|:------|:------------|
| `answer` | Natural-language answer grounded in your data, with inline `[^N]` markers |
| `sources_flat` | Flat evidence list. `[^1]` maps to `sources_flat[0]`, `[^2]` maps to `sources_flat[1]`, and so on |
| `citations` | Parsed citation markers with answer spans and source URNs |
| `validation` | Strict citation validation result, warnings, and errors |
| `cache_hit` | Whether the answer came from the ASK cache |
| `provider` | Which AI provider generated the answer |
| `model` | Which model was used |
| `prompt_tokens` | Tokens consumed by the context + question |
| `completion_tokens` | Tokens in the generated answer |
| `cost_usd` | Estimated provider cost |

Planner-first factual responses additionally include `intent`,
`exploratory_queries`, `final_query`, `final_query_params`, `reasoning`, and
`plan_summary`. `executed_query` remains as a compatibility alias for
`final_query`.

### Grounding and citations

ASK returns inline, server-validated citations by default. The contract is
defined in [ADR 0013](../../../.red/adr/0013-ask-grounding-citations.md), created from
GitHub issue [#392](https://github.com/reddb-io/reddb/issues/392), and is the
core AI-native wedge from [PRD #391](https://github.com/reddb-io/reddb/issues/391).

| Field | Description |
|:-------|:------------|
| `sources_flat` | Ordered source rows with `kind`, `urn`, `content`, and `score`. |
| `citations` | JSON array of `{ marker, span: [start, end], urn }` parsed out of `answer`. |
| `validation` | JSON object `{ ok, warnings, errors }`. Strict mode retries once on structural citation failure, then returns a validation error if the answer is still malformed. |

Sample SQL ASK row with citations:

```json
{
  "answer": "Host 10.0.0.5 was hit by SSH brute force[^1] then a malware drop[^2].",
  "sources_flat": [
    { "kind": "table", "urn": "reddb:incidents/1", "content": "...", "score": 0.93 },
    { "kind": "table", "urn": "reddb:incidents/2", "content": "...", "score": 0.91 }
  ],
  "citations": [
    { "marker": 1, "span": [46, 50], "urn": "reddb:incidents/1" },
    { "marker": 2, "span": [71, 75], "urn": "reddb:incidents/2" }
  ],
  "validation": { "ok": true, "warnings": [], "errors": [] },
  "cache_hit": false,
  "provider": "groq",
  "model": "llama-3.3-70b-versatile",
  "prompt_tokens": 1847,
  "completion_tokens": 28,
  "cost_usd": 0.0042
}
```

New clients should consume `sources_flat` and `citations`. The older bucketed
view can be derived from source `kind`, but it is no longer the primary ASK
shape shown in docs.

### Via SQL

You can also ask questions directly in SQL. If you set a default provider in Step 2, you can omit `USING`:

```sql
ASK 'which hosts had critical incidents and what should we investigate first?'
```

Or specify the provider and model inline:

```sql
ASK 'what is the most likely attack chain across all hosts?' USING groq MODEL 'llama-3.3-70b-versatile' DEPTH 2
```

Use the production controls inline when you need a strict, cacheable, streamed
answer from a specific provider:

```sql
ASK 'what is the most likely attack chain across all hosts?'
  USING 'groq,openai'
  MODEL 'llama-3.3-70b-versatile'
  STRICT ON
  STREAM
  CACHE TTL '5m'
  LIMIT 5
  DEPTH 2
```

`STREAM` sends `sources_flat` first, then answer-token frames, then the final
`validation` frame over HTTP/SSE. Postgres-wire always returns the non-streaming
single-row result.

Run it through the query endpoint:

```bash
curl -X POST http://127.0.0.1:5000/query \
  -H 'content-type: application/json' \
  -d '{"query": "ASK '\''which hosts had critical incidents and what should we investigate first?'\'' USING groq"}'
```

---

## Step 9: Monitor Changes in Real-Time

Every insert, update, and delete emits a change event. Poll the CDC endpoint to track what happened since your last checkpoint.

```bash
curl -s 'http://127.0.0.1:5000/changes?since_lsn=0&limit=10'
```

Expected response:

```json
{
  "ok": true,
  "events": [
    {
      "lsn": 1,
      "timestamp": 1744329600000,
      "operation": "insert",
      "collection": "incidents",
      "entity_id": 1,
      "entity_kind": "table"
    },
    {
      "lsn": 2,
      "timestamp": 1744329600100,
      "operation": "insert",
      "collection": "incidents",
      "entity_id": 2,
      "entity_kind": "table"
    }
  ],
  "next_lsn": 7
}
```

Use `next_lsn` as your cursor for the next poll:

```bash
curl -s 'http://127.0.0.1:5000/changes?since_lsn=7&limit=10'
```

This gives you a real-time audit trail. Build alerting pipelines, sync to external systems, or trigger automated analysis on every new incident.

---

## What's Happening Under the Hood

Here is what each command does internally, so you understand the machinery behind the one-liners.

### ASK = Context Search + LLM Synthesis

```
ASK 'question'
  ├─ Retrieve context                  ← BM25 + vector + graph, RLS-aware
  ├─ Fuse and prune                     ← RRF ordering, LIMIT source budget
  ├─ Build sources_flat                 ← stable URNs for every source
  ├─ Prompt with sandboxed sources      ← source text is data, not instructions
  ├─ Call LLM provider                  ← Groq/OpenAI/Anthropic/Ollama/etc.
  ├─ Validate citations                 ← `[^N]` must resolve to sources_flat
  └─ Audit + optional cache             ← red_ask_audit, CACHE TTL / NOCACHE
```

With `ai.ask.planner = false` in `red.config` (explicit opt-out), plain
`ASK` follows the retrieval-RAG path above. With the planner enabled, factual
questions enter a bounded tool loop: visible catalog discovery, optional
parameterized exploratory reads through `reddb_query`, then one final
parameterized RQL query through `reddb_final_query`. OpenAI-compatible and
Anthropic providers receive a structured message transcript and native tool
schemas; text-only providers use the same bounded state machine through the
compatibility envelope. If
you need deterministic cross-collection retrieval without an LLM, use SQL/RQL
directly:

```sql
SELECT * WHERE host = $1
```

That form is parsed as the universal source `any`, equivalent in intent to
`FROM ANY` plus a `WHERE` filter.

A **factual** planner-first `ASK` generates that query shape for you,
auto-executes every tool under the tenant, structured principal, role,
snapshot, IAM, RLS, and collection policies captured from the caller, and
answers only from the final-query rows. Its result separates
`exploratory_queries` from `final_query`/`final_query_params` and includes an
auditable `reasoning` action trace (not private model chain-of-thought).
To inspect the generated query without running it, add `PLAN`:

```sql
ASK 'host 10.0.0.5' PLAN
```

`ASK ... PLAN` returns the routed `intent`, the `candidate_query`, its
`candidate_type`, and a `mutating` flag — **it does not execute the candidate
and does not call the synthesis model**. `EXPLAIN ASK '…'` goes one step
lighter, returning the retrieval/provider/cost `plan` plus the intent and
candidate query while running at most the planner call.

> The `AS RQL` and `EXECUTE` clauses were removed in the ADR 0068 clean break
> (#1751). Read-only candidates auto-execute by default; `PLAN` is the
> inspection-only replacement. The removed clauses reject with a didactic
> parse error that names `PLAN`.

### SEARCH CONTEXT = 3-Tier Strategy

The context search uses three tiers, stopping when it has enough results:

1. **Field-value index** &mdash; exact match on context-indexed fields (`O(1)`)
2. **Token index** &mdash; tokenized keyword matching across all fields
3. **Global scan** &mdash; full scan as a last resort

After matching, it expands results by traversing graph edges and following cross-references between entities.

### AUTO EMBED = Insert + Embed + Store

`WITH AUTO EMBED (field)` on an INSERT:

1. Inserts the row into the table
2. Extracts the specified field values
3. Calls the embedding API (OpenAI, Ollama, etc.)
4. Stores the resulting vector linked to the row

### CDC = Change Event Stream

Every write operation (INSERT, UPDATE, DELETE) appends an event to the CDC buffer with a monotonically increasing LSN (Log Sequence Number). Consumers poll `/changes?since_lsn=N` to read events incrementally.

### Retrieval grounding vs. deterministic analytics

`ASK` and `SEARCH CONTEXT` are *retrieval-grounded* commands: every answer is
synthesised from rows the engine actually returned, and the LLM is sandboxed
behind `sources_flat`. Deterministic calculations &mdash; counts, sums,
percentiles, joins, time-bucketed rollups &mdash; stay on the SQL / engine
paths. The provider boundary is enforced as follows:

| Concern | Routed through | Why |
|:--------|:----------------|:----|
| `SELECT … COUNT/SUM/AVG/MIN/MAX(…)` | SQL planner + executor | Exact, reproducible, no network call. |
| `SEARCH CONTEXT 'term'` | Multi-tier index (field → token → scan) | Returns table rows, documents, KV entries, graph nodes/edges, and vectors when each backing collection exists. Empty result set when nothing matches &mdash; the contract is "ground or fall silent". |
| `ASK '…'` | Retrieval-RAG by default; planner-first funnel + bounded tools + synthesis when enabled | For factual planner-first questions, catalog/exploratory calls guide the plan, one final read-only RQL query supplies all answer evidence, and the LLM rewrites only those final rows into a citation-bearing sentence. |
| `ASK '…' PLAN` | Planner-first funnel + planner LLM | Returns the routed intent + parser-validated candidate query without executing the candidate and without the synthesis call. |
| `EXPLAIN ASK '…'` | Planner-first funnel + planner LLM (at most) | Returns the retrieval/provider/determinism/cost plan plus the routed intent and candidate query — never executes or synthesizes. |
| Missing or unsupported analytics inside an `ASK` question | Pipeline short-circuits with a structured error OR returns an answer that openly cites "no matching sources" | The LLM never invents a number; it can only quote what `sources_flat` contains. |

A practical rule: if the question is a calculation (`how many incidents are
open?`, `what is the p95 of cpu.usage in the last hour?`), use SQL &mdash; the
engine is deterministic, RLS-aware, and cheaper. Reserve `ASK` for
"summarise / explain / correlate" prompts that need to weave grounded rows
into natural language. The conformance test
[`tests/e2e_ask_search_conformance.rs`](https://github.com/reddb-io/reddb/blob/main/tests/e2e_ask_search_conformance.rs)
pins this boundary against a mock provider in CI so future changes cannot
silently hand calculations off to the LLM.

---

## Follow up on a previous answer

In RedUI, ask which collection has the most rows, then ask “And the second largest?” in the same conversation. Expand **Executed steps** on an answer to inspect the ordered tool calls, their arguments, the observed row counts, and the final SQL. **New conversation** starts another thread.

The human-readable CLI prints the answer by default. Pass `--verbose` to display the executed steps with the answer. Use the structured JSON result to obtain a continuation when driving a conversation programmatically. Send both commands to the same running server. Separate local CLI invocations each open a new database runtime.

```sql
ASK 'Which collection has the most rows?' THREAD 'new';
ASK 'And the second largest?' THREAD '<continuation from the previous result>';
```

On `POST /ai/ask`, send `{"question":"Which collection has the most rows?","thread":"new"}`, then pass the returned `continuation` as the next request's `thread`. Both entry points use the same database runtime. Each continuation refers to a completed turn and can be reused to branch from that point.

The server keeps the last eight user questions in memory for each continuation. The next turn reads evidence using the current permissions. Continuations belong to the caller and effective tenant, and expire on server restart or eviction from the 256-entry cache. With authentication disabled, possession of a continuation grants access to that conversation's question history.

## Next Steps

- **[AI Providers](/api/http.md#ai)** &mdash; Configure multiple providers, set aliases, rotate keys
- **[Graph Analytics](/guides/graph-analytics.md)** &mdash; Build network graphs from your incidents and run PageRank, community detection, and shortest-path queries
- **[Vector Search App](/guides/vector-search.md)** &mdash; Deep dive into HNSW, IVF, and hybrid search
- **[Backup & Recovery](/api/http.md#backup--recovery)** &mdash; Enable scheduled backups and WAL archiving
- **[Configuration Reference](/getting-started/configuration.md)** &mdash; Full list of `red.*` config keys for tuning AI, search, and storage behavior
