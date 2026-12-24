# Configuration

RedDB is configured through three layers: CLI flags, environment variables, and the `red.config` Config collection. All runtime settings can be managed via HTTP without restart.

If you need the terminology for router, transport, embedded mode, and the `red` binary, read [Modes and Transports](/getting-started/modes-and-transports.md) first.

## Server Flags

```bash
red server [flags]
```

| Flag | Short | Description | Default |
|:-----|:------|:------------|:--------|
| `--path` | `-d` | Persistent database file path (omit for in-memory) | `./data/reddb.rdb` |
| `--bind` | `-b` | Routed front-door bind address when no explicit transports are selected; otherwise legacy single-transport bind address | router `127.0.0.1:5050` |
| `--grpc` | | Enable the gRPC API | disabled unless selected explicitly or by default fallback |
| `--http` | | Enable the HTTP API | `false` |
| `--grpc-bind` | | Explicit gRPC bind address `host:port` | |
| `--http-bind` | | Explicit HTTP bind address `host:port` | |
| `--wire-bind` | | Explicit wire TCP bind address `host:port` | |
| `--wire-tls-bind` | | Explicit wire TLS bind address `host:port` | |
| `--wire-tls-cert` | | TLS certificate PEM for `--wire-tls-bind` | auto-generated if omitted |
| `--wire-tls-key` | | TLS private key PEM for `--wire-tls-bind` | auto-generated if omitted |
| `--role` | `-r` | Replication role: `standalone`, `primary`, `replica` | `standalone` |
| `--primary-addr` | | Primary gRPC address for replica mode | |
| `--read-only` | | Open database in read-only mode | `false` |
| `--no-create-if-missing` / `REDDB_NO_CREATE_IF_MISSING=true` | | Refuse to start (exit `66`, `RED_DATA_MISSING`) unless `--path` already holds a store, even with `--vault` / `--bootstrap-preset`. See [Requiring existing data](/api/cli.md#requiring-existing-data) | `false` |
| `--auth` / `REDDB_AUTH=true` | | Enable authentication | `false` |
| `--require-auth` / `REDDB_REQUIRE_AUTH=true` | | Reject anonymous requests; implies auth | `false` |
| `--vault` / `REDDB_VAULT=true` | | Enable encrypted auth/secret vault | `false` |
| `--no-auth` / `REDDB_NO_AUTH=true` | | Hard-disable auth and vault for local/dev boots | `false` |
| `--bootstrap-preset` / `REDDB_BOOTSTRAP_PRESET` | | First-boot preset: `simple`, `production`, `regulated`, `cloud` | `simple` |
| `--bootstrap-manifest` | | First-boot manifest JSON path. Can supply the preset/admin intent with `password_file` secrets from mounted files. Set the certificate file with `REDDB_BOOTSTRAP_CERT_OUT`. | |

Recommended patterns:

```bash
# Simplest local default: one router port that accepts HTTP, gRPC, and wire
red server --path ./data/reddb.rdb
```

```bash
# Explicit HTTP + gRPC listeners
red server \
  --path ./data/reddb.rdb \
  --grpc-bind 127.0.0.1:55055 \
  --http-bind 127.0.0.1:5000
```

```bash
# Dedicated wire listener
red server \
  --path ./data/reddb.rdb \
  --wire-bind 127.0.0.1:5051
```

```bash
# First boot from a mounted manifest, with no secrets on argv
REDDB_BOOTSTRAP_CERT_OUT=/run/reddb/bootstrap/certificate \
red server --path /data/reddb.rdb --vault --require-auth \
  --bootstrap-manifest /etc/reddb/bootstrap.json
```

Rules of thumb:

- Use plain `red server --path ...` when you want the default router on `127.0.0.1:5050`.
- Use `--grpc-bind` and `--http-bind` when you want explicit public listener addresses.
- Use `--bind` only when you intentionally want the legacy single-transport style or the default router front-door.

## Logging

RedDB uses structured logging via `tracing` + `tracing-subscriber`.
Every request carries correlation fields (connection id, transaction
xid, tenant, authenticated user) through spans, so ops teams can
filter noise in prod and debug MVCC/RLS issues without grepping by
hand.

### Flags

| Flag | Default | Purpose |
|------|---------|---------|
| `--log-dir <path>` | parent dir of `--path` + `/logs` | Directory for rotating daily log files |
| `--log-level <level>` | `info` | trace / debug / info / warn / error (or RUST_LOG expression) |
| `--log-format <fmt>` | `pretty` | `pretty` (coloured) or `json` (NDJSON) |
| `--log-keep-days <N>` | `14` | How many rotated files to keep — janitor purges older |
| `--no-log-file` | off | Disables file output, stderr-only |

### Behaviour

- stderr always receives logs (pretty or JSON per `--log-format`)
- When `--log-dir` resolves to a writable path, a daily-rotating file
  appender also writes `reddb.log.YYYY-MM-DD` into that dir; a
  background janitor runs every hour purging files older than
  `--log-keep-days`
- `RUST_LOG` overrides `--log-level` when set (standard
  `tracing-subscriber::EnvFilter` syntax)
- Fields stamped on every record when available: `conn_id`,
  `tenant`, `query_len`, `transport`, `bind`, `peer`, `err`

### Examples

**Default server** — stderr pretty, rotating files next to the DB:

```bash
red server --path /var/lib/reddb/data.rdb
# tail -f /var/lib/reddb/logs/reddb.log.2026-04-17
```

**Production JSON** to ship to Loki / ELK / Datadog:

```bash
red server --path /var/lib/reddb/data.rdb \
  --log-format json --log-level info
```

**Noisy debug** for a specific subsystem:

```bash
RUST_LOG=reddb::wire=debug,reddb::runtime=info red server --path ...
```

**Stderr-only** (container with external log collector):

```bash
red server --path ./data.rdb --no-log-file --log-format json
```

### NDJSON example

```json
{"timestamp":"2026-04-17T13:42:01.123Z","level":"INFO","fields":{"transport":"wire","bind":"127.0.0.1:50080","message":"listener online"},"target":"reddb::wire::listener"}
{"timestamp":"2026-04-17T13:42:05.456Z","level":"INFO","span":{"conn_id":7,"tenant":"acme","query_len":28,"name":"query"},"fields":{"message":"listener online"},"target":"reddb::runtime::impl_core"}
```

Correlation via `jq`:

```bash
jq -c 'select(.span.conn_id == 7)' reddb.log.2026-04-17
jq -c 'select(.span.tenant == "acme" and .level == "ERROR")' reddb.log.2026-04-17
```

### Embedded mode

The library does not install the global subscriber — embedders own
it. Call `reddb::telemetry::init(cfg)` once at startup with your
`TelemetryConfig` (same shape as the server flags) and keep the
returned guard alive for the process lifetime.

## Storage Modes

### In-Memory

Omit `--path` to run entirely in RAM. Useful for development and testing:

```bash
red server --http --bind 127.0.0.1:5000
```

### Persistent (File-Backed)

Specify `--path` to persist data to disk with WAL-based durability:

```bash
red server --path ./data/reddb.rdb --grpc-bind 127.0.0.1:55055 --http-bind 127.0.0.1:5000
```

#### Scratch directory and audit log

A writable server keeps its working files on the data volume, in the
support directory next to the data file (`<data>.red/`):

| Path | Contents |
|---|---|
| `<data>.red/logs/audit.log` | Audit log (hash-chained JSON lines) and its rotated `audit.log.<ts>.zst` archives. On a primary or a replica, it is `.audit.log` in the folder of the data file |
| `<data>.red/tmp/` | Scratch: aggregation spill batches, backup and WAL-archive staging, lease and snapshot staging, credential and control-record transfers |

Both directories are created with mode `0700`. At startup the server locks the
scratch directory and removes the `reddb-*` files a crashed process left
behind. It refuses to start on a scratch directory that is a symlink, that
contains the database, that is owned by another user, or that is not empty
and was not created by RedDB.

| Variable | Default | Effect |
|---|---|---|
| `REDDB_TEMP_DIR` | unset | Put scratch on another filesystem. The server uses its own `reddb-<hash of the data path>` subdirectory, never the directory itself, so several servers can share one root. |
| `REDDB_TEMP_MAX_BYTES` | ¼ of the free space at startup | Cap on aggregation spill. Past it the query fails instead of filling the volume the database writes to. `0` disables the cap. Backup, lease and credential staging are small transfers and are not counted. |
| `RED_AUDIT_MAX_BYTES` | `67108864` (64 MiB) | Size at which the active audit log rotates. |
| `RED_AUDIT_MAX_ARCHIVES` | `16` | Rotated archives kept. Each pruning writes an `audit.archive_pruned` event with the hash of the last removed event, so the remaining chain stays verifiable. `0` keeps every archive; when every event must be retained, also stream them with `RED_AUDIT_STREAM_URL`. |

The slow-query log goes to stderr unless a layout tier routes it to
`<data>.red/logs/`.

On NFS, `flock` is local to each node (NFSv3 mounted with `nolock`), so two
nodes cannot exclude each other from a shared scratch directory, and spill
there pays network latency. Point `REDDB_TEMP_DIR` at a node-local directory,
for example a Kubernetes `emptyDir`, and set `REDDB_TEMP_MAX_BYTES` below that
volume's size limit.

`red compact` and `red recover-paged-wal` skip `tmp/` and verify the
`logs/` audit chain before copying it.

### Read-Only

Open an existing database without writes:

```bash
red server --http --path ./data/reddb.rdb --read-only --bind 127.0.0.1:5000
```

## Deployment Profiles

RedDB supports three deployment profiles, each with different operational characteristics:

| Profile | Use Case | Characteristics |
|:--------|:---------|:----------------|
| **Embedded** | Library usage inside a Rust process | Direct function calls, no network, lowest latency |
| **Server** | Standalone database server | Router, HTTP, gRPC, and optional wire transport, connection pool, full operational surface |
| **Serverless** | Edge/function workloads | Attach/warmup/reclaim lifecycle, ephemeral connections |

Query the active profile:

```bash
curl http://127.0.0.1:5000/deployment/profiles?profile=server
```

## Replication

### Primary Mode

Use an empty folder, or one that a primary created. The database of a single server can't be
started with `--role primary`. See [how to move it](../reference/limitations.md#known-issues).

```bash
red server \
  --path ./data/primary.rdb \
  --role primary \
  --grpc-bind 0.0.0.0:55055 \
  --http-bind 0.0.0.0:5000
```

### Replica Mode

If the primary already has several MB of rows, both servers need a setting and enough free
memory. First read
[Before you start a new replica](../deployment/replication.md#before-you-start-a-new-replica).

```bash
red replica \
  --primary-addr http://primary-host:55055 \
  --path ./data/replica.rdb \
  --grpc-bind 0.0.0.0:55055 \
  --http-bind 0.0.0.0:5000
```

Check replication status:

```bash
curl http://primary-host:5000/replication/status
```

## Global CLI Flags

These flags work with any `red` command:

| Flag | Short | Description |
|:-----|:------|:------------|
| `--help` | `-h` | Show help for the command |
| `--json` | `-j` | Force JSON output |
| `--output FORMAT` | `-o` | Output format: `text`, `json`, or `yaml` |
| `--verbose` | `-v` | Verbose output |
| `--no-color` | | Disable colored output |
| `--version` | | Show version |

## Runtime Configuration (`red.config`)

RedDB stores runtime settings in the `red.config` collection using bare dot-notation content keys. The collection name is not repeated inside a key: use `ai.inference.provider`, never `red.ai.inference.provider` or `red.config.ai.inference.provider`. Changes take effect immediately without restart.

### Import / Export

```bash
# Export all config as nested JSON
curl http://127.0.0.1:5000/config

# Import from JSON file
curl -X POST http://127.0.0.1:5000/config -d @examples/config.json

# Override specific values (new AI schema — ADR 0068 §5)
curl -X POST http://127.0.0.1:5000/config \
  -d '{"ai":{"inference":{"provider":"ollama"},"embeddings":{"provider":"ollama"},"providers":{"ollama":{"models":{"inference":"llama3","embeddings":"nomic-embed-text"}}}}}'
```

See [`examples/config.json`](https://github.com/reddb-io/reddb/blob/main/examples/config.json) for a longer example.

### SQL Commands

You can read and write configuration directly from the query engine:

```sql
-- Set a config value
SET CONFIG ai.inference.provider = 'groq';
SET CONFIG storage.hnsw.ef_search = 100;

-- Show all config
SHOW CONFIG

-- Show config subtree
SHOW CONFIG ai
SHOW CONFIG storage.hnsw
```

### Individual Key API

Read, write, or delete a single config key via HTTP:

```bash
# Read a key or subtree
curl http://127.0.0.1:5000/config/ai.inference.provider

# Set a key
curl -X PUT http://127.0.0.1:5000/config/ai.inference.provider \
  -H 'content-type: application/json' \
  -d '{"value": "groq"}'

```

`red.config` keeps a versioned history per key and has no delete: to change
a setting, set it to the value you want. `DELETE /config/{key}` checks the
same permissions and then answers `400`.

Every config write path (`SET CONFIG`, `PUT CONFIG red.config …`, these HTTP
routes, `POST /config`, `/v1/config/red.config/…`, the MCP config tools,
`POST /ai/credentials` and the local AI model registry) applies the same
permissions, key by key: under IAM the `config:write` capability, otherwise
a write role, and an **admin** for the `auth`, `ai`, `backup`, `wal`,
`secret`, `iam`, `acl`, `policy`, `replication`, `routing`, `grpc`, `redwire`,
`logging` and `durability` namespaces (the namespace key and everything under
it, in any case) and for `storage.time_series.max_series_per_collection`.

The settings of the server apply to every tenant, so a user of a tenant can
never write them, not even as its admin. That includes the names above and
everything under `ask`, `cache`, `cdc`, `concurrency`, `control_events`,
`disk_space`, `ec`, `functions`, `http`, `indexes`, `kv`, `probabilistic`,
`query`, `queue`, `rest`, `runtime`, `schema`, `search`, `server`, `slow_query`,
`storage`, `stream`, `system`, `timeline`, `timeseries` and `vcs`. Keep the settings of an application under a name of its
own, such as `myapp.limit`. To choose the durability of one table, use its own option,
`WITH (durability = '...')`. Keys must be dot-separated segments
without spaces or `/`. HTTP writes are recorded in the control-event ledger
with the actor, one `config.write` event per key.

Reads (`SHOW CONFIG`, `GET /config`, `GET /config/{key}`, `GET`/`LIST
CONFIG red.config`) need `config:read` under IAM, and show `<redacted>` in
place of the values in the sensitive namespaces `auth`, `ai`, `backup`, `wal`,
`secret`, `iam`, `acl` and `replication` to anyone but an admin.
The inline SQL resolvers (`CONFIG('key')`, `$config.key`,
`KV('red.config', 'key')`) follow the same rule: for a non-admin a key in a
sensitive namespace resolves to `NULL`.

Next to the settings, `red.config` holds state the engine keeps for itself,
such as which tables have row security or tenancy, partitions, sequences, the
ranking and analytics registries, the first-boot record, and how far
replication and backups have progressed. No config write path changes those
keys, not even for an admin: use the statement that owns them, for example
`ALTER TABLE`. Settings such as `replication.replica_id` and `timeline.id` stay
yours to change. The keys that name collections and the first-boot record are
visible only to an admin outside any tenant; every other caller gets a listing
without them. The same admin is needed to set `rest.resources`.

`red.config` is a system collection, not a KV or row collection. The generic
collection surfaces (`/collections/red.config/…` rows, entities, scan, kvs,
bulk and watch, `/v1/kv/red.config/…`, `KV PUT/GET/LIST/DELETE`) and SQL
(`SELECT … FROM red.config`, joins and subqueries included) never write it,
and serve it only to an admin outside any tenant. An admin of a tenant uses
`SHOW CONFIG` or `GET /config`. Search (`/search`, `/text/search`,
`/multimodal/search`, `/hybrid/search`, `/context`, similarity and IVF
search, `SEARCH` commands, ASK retrieval and `SELECT … FROM any`) never reads
or scores `red.config` or any other system collection (`red`, `red.*`) for
anyone else.

On a server with auth enabled but login not required (`--auth` without
`--require-auth`), sensitive values resolve to `NULL` or show `<redacted>` for
a request without a login, system collections are not readable or searchable,
and it writes no config at all. What else it can do is in
[Login on, but not required](../security/overview.md#login-on-but-not-required).
Only embedded/library use and a server with auth entirely off skip these
checks; such a server has no access protection at all.

The retired `red_config` name is reserved: every API refuses it
and no collection can be created with it (in any case). Stores still holding
it are covered in the offline compaction guide.

### Resolution Order

For any setting, RedDB checks in order:

1. **Environment variable** (e.g., `REDDB_AI_PROVIDER`)
2. **`red.config` Config collection** (e.g., `ai.inference.provider`)
3. **Hardcoded default**

**When the server starts, a setting stored in the database wins over the config file**
(`REDDB_CONFIG_FILE`, by default `/etc/reddb/config.json`). The file only fills in settings
that are not stored yet, and a new database stores its own default for most settings at its
first start. **So don't use the file for backups, the log or the durability.**
[See what to use instead](../reference/limitations.md#known-issues).

### AI & LLM (`ai.*` inside `red.config`)

The AI namespace splits **inference** (generation, ASK) from **embeddings**
(AUTO EMBED, SEARCH SIMILAR TEXT). Each task has a *pointer* naming which
provider serves it, and each provider has a **models block** naming the
model to use for each modality. For any AI call the resolution order is:

**ASK-specific config → task pointer → the pointed provider's `models`
block → the provider's built-in default.**

`ASK … USING <provider>` overrides the **inference** side only; embeddings
keep following the embeddings task pointer. A task pointer aimed at a
provider that lacks the modality (e.g. Anthropic has no embeddings API)
fails with a didactic error naming the pointer to fix — RedDB never
silently re-routes to a different provider.

| Key | Default | Description |
|:----|:--------|:------------|
| `ai.ask.provider` | — | ASK planner provider (wins over the inference pointer) |
| `ai.ask.model` | inference model | ASK model (wins over the provider models block) |
| `ai.ask.planner` | `true` | Enable planner-first routing and read-only candidate execution for ordinary ASK queries; `ASK ... PLAN` remains explicit |
| `ai.ask.planner_model` | ASK model | Planner model for the ASK planner |
| `ai.ask.effort` | — | Default ASK plan budget in steps. `low` = 1, `medium` = 2, `high` = 3, `xhigh` = 5, `xxhigh` = 7. A query can override it with either `EFFORT` or `STEPS`. Unset or unrecognized levels use the configured ceiling. |
| `ai.ask.max_plan_steps` | `3` | Hard cap shared by ASK planning, the terminal query and any additional evidence reads |
| `ai.ask.pricing` | unset | [USD per million input and output tokens](#ask-budget-prices) for ASK queries with `BUDGET` |
| `ai.ask.evidence_review` | `off` | Optional review of factual answers. `chat` uses the synthesis model. `systemone` also scores possible omissions and contradictions with Jev when the selected provider is OpenRouter. See [evidence review](#ask-evidence-review). |
| `ai.collection_descriptions.auto_enrich` | `false` | Generate missing collection and attribute descriptions after collection DDL; Cloud may enable this for its AI plan |
| `ai.default.provider` | `openai` | Global fallback provider when no task pointer is set |
| `ai.default.model` | provider default | Global fallback inference model |
| `ai.inference.provider` | `openai` | Task pointer: which provider generates |
| `ai.embeddings.provider` | `openai` | Task pointer: which provider embeds |
| `ai.providers.{provider}.base_url` | — | Custom API base URL for a provider |
| `ai.providers.{provider}.models.inference` | provider default | Inference model for that provider |
| `ai.providers.{provider}.models.embeddings` | provider default | Embeddings model for that provider |
| `ai.providers.{provider}.tokens.{alias}.secret_ref` | — | Optional reference to `red.secret.ai.providers.{provider}.tokens.{alias}` |
| `ai.max_embedding_inputs` | `256` | Max inputs per embedding batch |
| `ai.max_prompt_batch` | `256` | Max prompts per batch |
| `ai.timeout.connect_secs` | `10` | API connection timeout |
| `ai.timeout.read_secs` | `90` | API read timeout |

`auto_enrich` uses the configured inference provider and runs after successful
collection DDL. It needs an inference credential; it never requires an embeddings
API. Cloud can enable the flag and supply a managed inference allowance, while a
local installation can opt in with its own provider. Manual descriptions take
priority over generated suggestions.
For a container environment override, set
`REDDB_AI_COLLECTION_DESCRIPTIONS_AUTO_ENRICH=true`.

### ASK budget prices

For a query with `BUDGET`, set a JSON object keyed by the provider token,
a slash and the exact model identifier. These example rates are illustrative.

```sql
SET CONFIG ai.ask.pricing = '{"openai/example-model":{"input":0.5,"output":2}}';
```

Both rates are positive USD per million tokens, rounded up to the nearest
millionth of a dollar per million tokens. The maximum rate is 1,000,000.
With a price table, include each planner, synthesis, fallback and review model.
A missing or invalid price blocks the relevant call. With the setting unset,
the estimate uses the existing ASK rate of $1 per million tokens. This table
does not change the separate tenant daily cost calculation.

### ASK evidence review

For a factual ASK, the default `off` keeps the final query as the only evidence.
To check the draft with the same synthesis provider and model, run
`SET CONFIG ai.ask.evidence_review = 'chat'`. Each additional read must quote a
literal part of the question and pass the read-only parser and the caller's
access checks. The first round allows four queries and the second allows two.
Each attempted read consumes a remaining plan step. With a three-step budget
and one step already spent, at most two more reads can run.

With `systemone`, the synthesis provider must already be OpenRouter. This mode
sends the draft, question and final rows to `typesafe/jev-1.16` on that same
connection. A measured comparison gets a separate editing pass if relevance
and omission both score at least 0.65, or if a contradiction scores at least
0.65. Other providers keep the original answer in this mode.

Each pass accepts up to eight edits with row references. The server generates
the citations. An invalid edit has no effect. Empty or failed reads supply no
evidence. Review calls consume the tenant's ASK allowance. A row reference
identifies the evidence used by the model and cannot guarantee that the model
interpreted it correctly.

When an edit cites an extra row, `reasoning.evidence_policy` becomes
`final_query_and_review`. The added `sources_flat` entries include the SQL,
question excerpt, one-based row position, SQL limit and truncation flags under `review`.
The original query and its source numbers stay intact. Exploratory planner
observations remain excluded. Set the mode back to `off` to disable the pass.

> **Clean break (ADR 0068 §5):** the per-credential base-URL shape
> `ai.{provider}.{alias}.base_url` was removed. Use
> `ai.providers.{provider}.base_url` instead.

### Server (`server.*`)

| Key | Default | Description |
|:----|:--------|:------------|
| `server.max_scan_limit` | `1000` | Max rows in a single scan |
| `server.max_body_size` | `1048576` | Max HTTP body size (1 MB) |
| `server.read_timeout_ms` | `5000` | HTTP read timeout |
| `server.write_timeout_ms` | `5000` | HTTP write timeout |

### Storage (`storage.*`)

| Key | Default | Description |
|:----|:--------|:------------|
| `storage.page_size` | `4096` | Page size in bytes |
| `storage.page_cache_capacity` | `100000` | Page cache capacity |
| `storage.auto_checkpoint_pages` | `1000` | Checkpoint after N dirty pages |
| `storage.snapshot_retention` | `16` | Snapshots to keep |
| `storage.segment.max_entities` | `100000` | Entities per segment before sealing |
| `storage.segment.compression_level` | `6` | Compression level (0-9) |
| `storage.hnsw.m` | `16` | HNSW max connections per node |
| `storage.hnsw.ef_search` | `50` | HNSW query-time candidate list |
| `storage.ivf.n_lists` | `100` | IVF Voronoi cells |
| `storage.ivf.n_probes` | `10` | IVF cells to probe |
| `storage.bm25.k1` | `1.2` | BM25 TF saturation |
| `storage.bm25.b` | `0.75` | BM25 length normalization |

### Search & RAG (`search.*`)

| Key | Default | Description |
|:----|:--------|:------------|
| `search.rag.max_total_chunks` | `25` | Context chunks for LLM |
| `search.rag.similarity_threshold` | `0.8` | Vector similarity threshold |
| `search.rag.graph_depth` | `2` | Graph traversal depth |
| `search.fusion.vector_weight` | `0.5` | Vector weight in hybrid search |
| `search.fusion.graph_weight` | `0.3` | Graph weight in hybrid search |
| `search.fusion.dedup_threshold` | `0.85` | Deduplication similarity |

### Auth (`auth.*`)

To require a login, [create the first user](../deployment/first-boot.md) and start the server with
`--vault --require-auth`. Start an existing database with the same
login options every time: `--vault --require-auth`.

| Key | Default | Description |
|:----|:--------|:------------|
| `auth.session_ttl_secs` | `3600` | Session token lifetime, 60 s to 30 days (`REDDB_AUTH_SESSION_TTL_SECS`) |
| `auth.login.*` | see below | Login rate limit, source bans and account delay |

Every `auth.*` key is admin-only. The login-protection keys and
`auth.session_ttl_secs` take effect immediately, without a restart, and an
out-of-range value is refused when it is written (`SET CONFIG` or the HTTP
config API). Each has an environment variable that **locks** the key: the
environment value wins over `red.config` (even when `red.config` is
stricter), so a platform operator can pin a setting that a database admin
cannot change. An invalid environment value keeps the key locked at its
default and is reported as `env-invalid`. `SHOW CONFIG auth.login` lists every
login-protection setting with its effective value and its source (`env`,
`env-invalid`, `config` or `default`). Lowering `auth.session_ttl_secs` only
affects sessions issued afterwards; see
[Auth Methods, Tokens & Keys](../security/tokens.md#login-rate-limiting).

| Key | Env | Default |
|:----|:----|:--------|
| `auth.login.principal.burst` / `.refill_per_sec` | `REDDB_AUTH_LOGIN_PRINCIPAL_BURST` / `_REFILL_PER_SEC` | `10` / `1` |
| `auth.login.source.burst` / `.refill_per_sec` | `REDDB_AUTH_LOGIN_SOURCE_BURST` / `_REFILL_PER_SEC` | `0` / `2` |
| `auth.login.scram.burst` / `.refill_per_sec` | `REDDB_AUTH_LOGIN_SCRAM_BURST` / `_REFILL_PER_SEC` | `100` / `1` |
| `auth.login.max_keys` | `REDDB_AUTH_LOGIN_RATE_MAX_KEYS` | `10000` |
| `auth.login.ban.source` | `REDDB_AUTH_BAN_SOURCE` | `off` |
| `auth.login.ban.max_retry` | `REDDB_AUTH_BAN_MAXRETRY` | `5` |
| `auth.login.ban.find_time_secs` | `REDDB_AUTH_BAN_FINDTIME_SECS` | `600` |
| `auth.login.ban.ban_time_secs` | `REDDB_AUTH_BAN_BANTIME_SECS` | `600` |
| `auth.login.ban.factor` | `REDDB_AUTH_BAN_FACTOR` | `1` |
| `auth.login.ban.max_time_secs` | `REDDB_AUTH_BAN_MAXTIME_SECS` | `86400` |
| `auth.login.ban.recidive.max_bans` | `REDDB_AUTH_BAN_RECIDIVE_MAXBANS` | `5` |
| `auth.login.ban.recidive.find_time_secs` | `REDDB_AUTH_BAN_RECIDIVE_FINDTIME_SECS` | `86400` |
| `auth.login.ban.recidive.ban_time_secs` | `REDDB_AUTH_BAN_RECIDIVE_BANTIME_SECS` | unset (max time) |
| `auth.login.ban.ignore_cidrs` | `REDDB_AUTH_BAN_IGNORE_CIDRS` | `127.0.0.0/8,::1/128` |
| `auth.login.account_delay.mode` | `REDDB_AUTH_ACCOUNT_DELAY` | `auto` |
| `auth.login.account_delay.threshold` | `REDDB_AUTH_ACCOUNT_DELAY_THRESHOLD` | `5` |
| `auth.login.account_delay.min_ms` / `.max_ms` | `REDDB_AUTH_ACCOUNT_DELAY_MIN_MS` / `_MAX_MS` | `1000` / `30000` |
| `auth.login.account_delay.failure_reset_secs` | `REDDB_AUTH_ACCOUNT_FAILURE_RESET_SECS` | `900` |
| `auth.login.account_delay.all_sources_threshold` | `REDDB_AUTH_ACCOUNT_DELAY_ALL_SOURCES_THRESHOLD` | `50` |
| `auth.login.known_source_ttl_secs` | `REDDB_AUTH_KNOWN_SOURCE_TTL_SECS` | `2592000` |
| `auth.login.account_lock.failures` / `.secs` | `REDDB_AUTH_ACCOUNT_LOCK_FAILURES` / `_SECS` | `0` / `900` |
| `auth.login.guard.max_keys` | `REDDB_AUTH_LOGIN_GUARD_MAX_KEYS` | `10000` |

Durations are capped at a year. What each setting does is described in
[Auth Methods, Tokens & Keys](../security/tokens.md#login-rate-limiting).

### Control events (`control_events.*`)

| Key | Env | Default | Description |
|:----|:----|:--------|:------------|
| `control_events.retention` | `REDDB_CONTROL_EVENTS_RETENTION` | `7d` | Retention window of the `red.control_events` ledger: a duration (`48h`, `7d`, `30 days`) or `off` to keep every event |

The window becomes the collection's declarative retention policy, anchored on
the time each event was recorded. Expired events disappear from reads at once,
and the background retention sweeper deletes them in bounded batches through
the normal `DELETE` path, so the WAL and replicas see the same deletes. The
policy and the sweeper counters appear in `red.retention`
(`WHERE name = 'red.control_events'`).

The policy is applied at boot and again after
`SET CONFIG control_events.retention = '48h'`; an invalid value is rejected.
The env variable wins over `red.config` and is not persisted, so while it is set
a `SET CONFIG` is stored but has no effect until the env is removed. A stored
value that cannot be parsed falls back to `7d` with a warning. SQL DDL on
`red.*` stays refused: `ALTER TABLE red.control_events SET RETENTION` is not
the way to change it.

### Backup & Recovery (`backup.*`, `wal.*`, `cdc.*`)

Scheduled backups are [online backups](../operations/backup.md#online-backup).
They only work for a database in a single file without a vault. Set `backup.enabled` and
`backup.interval_secs` with `PUT /config`, then restart the server. See
[Make online backups regularly](../operations/backup.md#make-online-backups-regularly).

| Key | Default | Description |
|:----|:--------|:------------|
| `backup.enabled` | `false` | Enable scheduled backups |
| `backup.interval_secs` | `3600` | Backup interval (1 hour) |
| `backup.retention_count` | `24` | Not used yet. Old backups are never removed |
| `backup.upload` | `false` | Not used. A backup is uploaded when a store is set |
| `backup.backend` | `local` | Not used to choose the store. Set `RED_BACKEND` instead |
| `wal.archive.enabled` | `false` | Not used |
| `wal.archive.retention_hours` | `168` | Not used yet |
| `wal.archive.prefix` | `wal/` | Remote key prefix for WAL segments |
| `cdc.enabled` | `true` | Enable change data capture |
| `cdc.buffer_size` | `100000` | CDC event buffer capacity |

### Query Engine (`query.*`)

| Key | Default | Description |
|:----|:--------|:------------|
| `query.connection_pool.max_connections` | `64` | Max connections |
| `query.connection_pool.max_idle` | `16` | Max idle connections |
| `query.max_recursion_depth` | `1000` | Max CTE recursion depth |

## Performance Tuning

The keys most relevant to query performance are spread across the storage and query sections above. Here they are in one place for quick reference:

| Key | Default | Description |
|:----|:--------|:------------|
| `storage.hnsw.ef_search` | `50` | HNSW query-time precision (higher = more accurate, slower) |
| `storage.hnsw.m` | `16` | HNSW max connections (higher = better recall, more memory) |
| `storage.segment.max_entities` | `100000` | Entities per segment before sealing |
| `query.connection_pool.max_connections` | `64` | Max concurrent query connections |

### Automatic Optimizations

The following caches and runtime behaviors are enabled by default and require no configuration. They adapt automatically to workload and hardware.

| Feature | Default | Description |
|:--------|:--------|:------------|
| Result cache | 30s TTL, 1000 max entries | Identical SELECT queries return in <1ms; auto-invalidated on any write |
| Entity cache | 10K entries (LRU) | `get_any(id)` lookups cached -- O(1) instead of scanning all collections |
| CPU auto-detect | automatic | Parallel segment/collection scanning only on multi-core machines; single-core skips thread overhead |
| Hash join | automatic | O(n+m) join selected when cross-product exceeds 10K rows |
| Parallel segment scan | automatic | Sealed segments scanned concurrently via `std::thread::scope` |
| Background maintenance | automatic | Backup scheduling, retention, and WAL checkpoint run in a dedicated thread |

> [!TIP]
> These optimizations kick in when the query planner or runtime detects they will help. No configuration needed.

## Feature Flags (Compile-Time)

When using RedDB as a Rust crate, you control features at compile time:

```toml
[dependencies]
reddb-io = { version = "1.0", features = ["backend-s3", "otel"] }
```

| Feature | What It Enables |
|:--------|:----------------|
| `otel` | OpenTelemetry scaffolding |
| `backend-s3` | S3-compatible remote storage backend |
| `backend-turso` | Turso (libSQL) remote backend |
| `backend-d1` | Cloudflare D1 remote backend |

> [!NOTE]
> By default, no optional features are enabled. Crypto primitives and replication/fencing are part of the base crate; pager-level encryption-at-rest is not a v1.0 feature flag.
