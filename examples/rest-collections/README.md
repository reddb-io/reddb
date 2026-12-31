# REST collections playground

Build the RedDB branch containing the native HTTP routes. Python 3.10+ provisions the disposable Acme and Orbit database. RedDB serves both the playground and its API on one loopback port.

```sh
cargo build --locked --bin red
python examples/rest-collections/demo.py --red target/debug/red --enable-rest --open
python examples/rest-collections/demo.py --red target/debug/red --check
```

On Windows use `target/debug/red.exe`. The launcher prints a private local HTML file containing disposable application sessions. Ctrl+C stops the server and removes its temporary database.

## Publish a collection

The HTTP listener reads two operator-managed keys from `red.config`. The publication names the application-owned fields and unique public key. For example, for an existing collection named `projects`:

```sql
SET CONFIG rest.resources = '{"projects":{"fields":["slug","title"],"key":"slug"}}';
SET CONFIG rest.enabled = true;
```

The HTTP catalog also exposes the standard `/v1/rest/` alias. Continuation links use `/rest/v1/`. An authenticated client can now request `GET /rest/v1/projects` and `GET /rest/v1/projects/my-project` subject to the collection's native policies. Setting `rest.enabled` to `false` disables all collection routes. A missing key or any value other than boolean `true` yields 404 for an authenticated caller. The server reloads a changed publication on the next request. Replacing the JSON document replaces the entire publication.

Each resource can declare a list of required `insert` fields, optional UUID generation in its text key via `generate_key`, a list of writable `update` fields, and `delete: true`. The schema supplies defaults and validates inputs. A `relations` entry declares its `target`, `local` and `foreign` fields. For a to-one result set `one: true`. A many-to-many relation adds `via: [bridge, source_reference, target_reference]` and uses the destination's public key. Configure unique bridge pairs and a unique, immutable public key. See `publish()` in `demo.py` for the complete fixture.

## Authentication and rate limits

RedDB resolves the bearer on the HTTP request and installs its principal, role and tenant before calling the query executor. Use a native session from `POST /auth/login` or a native API key in `Authorization: Bearer <token>`. A `read` session with a select policy can GET its authorized rows, filters and relations. Authenticated mutations and queue reservations require `write` or `admin` plus the corresponding native policy. Invalid credentials receive 401. A denied operation receives 403. A tenant-invisible item receives 404. REST uses the server's policy store and requires no configuration-read permissions for application identities.

```sql
SET CONFIG rest.rate_limit.window_seconds = 60;
SET CONFIG rest.rate_limit.max_requests = 100;
```

The defaults are 60 seconds and zero requests (meter disabled). A positive quota spans all routes, sessions and API keys for the same tenant and username. A request is counted before checking the collection policy or validating its inputs. Excess requests receive 429 and a `Retry-After` header in seconds. Invalid quota configuration and counter failures return 503 before the data operation.

The meter uses an atomic KV increment with a TTL of twice the UTC window. A persistent database lazily opens a private sibling directory ending in `.rest-quota` with a separate database and WAL. A memory-only database keeps a private memory-only counter store. For multiple serving nodes, configure the same dedicated KV writer using `REDDB_REST_COUNTER_ORIGIN` and `REDDB_REST_COUNTER_TOKEN` on every node and synchronize their clocks. The writer needs a `rest_counters` KV collection and a dedicated credential with select and insert access to that collection. Use HTTPS for remote origins. Only loopback origins support HTTP. The native meter uses the writer's `/v1/kv/.../incr` verb.

## Public lead capture

With required authentication and REST enabled, the demo accepts a credential-free `POST /rest/v1/leads` with `{"form_id":"site","email":"person@example.test"}`. Two explicit settings grant this access:

1. The `leads` entry in `rest.resources` sets `visitor_insert` to `{"relation":"form","open_field":"accepting","deduplicate_by":"email"}`. The to-one relation resolves the published unique key of an ordinary forms table. The server reads its boolean `accepting` field and its tenant column. A missing or closed form returns 404. Only the configured insert fields may be supplied.
2. An administrator attaches a native IAM policy allowing `insert` on `table:leads` to the reserved visitor group through `PUT /admin/groups/__rest_visitor__/policies/public_capture`. Use `DELETE` on the same URL to revoke it. Decisions use the currently attached policies on every request, including in legacy RBAC mode. Row policies can use `FOR INSERT TO visitor`. The visitor has no individual `CURRENT_USER()`.

Declare a generated public key and a unique constraint on the destination tenant, form reference and email. The demo uses `UNIQUE (org, form_id, email)`. Additional unique keys must contain the generated ID or the entire deduplication key. For example, a global unique email index disables visitor intake with 503 because a conflict could disclose activity on another form. Both accepted first submissions and repeats receive an empty 201. Repeats leave the existing row intact. GETs, includes and SQL execution require their ordinary credentials.

Public requests use the same rate-limit window and KV backend, with separate `rest.rate_limit.visitor_per_ip` and `rest.rate_limit.visitor_per_publication` limits (60 and 1,000 requests per window by default). Zero disables the respective limit. The IP is the TCP peer seen by RedDB; browsers behind one reverse proxy share that peer budget.

## Try the workflow

1. Select **Acme · captação** and **Cadastrar lead**. A successful POST returns 201 with an empty body. Listing leads with that session returns 403.
2. Switch to **Acme · vendas**. List the new leads for the site form, copy an application key and try editing its status. **Orbit · vendas** gets 404 when requesting that Acme lead.
3. Open the seeded lead's form, documents and tags. Open the form's visits for a time window. The demo includes an invisible document, association and time-series point to exercise destination and bridge policies.
4. Select **Acme · worker** and reserve an event. Read its application key in `payload.after.id`. Confirm the delivery with the ACK example, then reserve again.

## Paginate and include relationships

Open **Leads com formulário e tags · paginado** and execute the request. With the Acme sales session, the first page contains L42, its form and its visible tags. **Próxima página** follows the server's continuation link to L43.

```http
GET /rest/v1/leads?limit=1&include=form,tags
GET /rest/v1/forms?include=leads
GET /rest/v1/forms/site/leads?status=eq.new&include=tags
```

List bodies stay JSON arrays. The default page size is 25. Clients can set a positive integer `limit` up to the configured maximum (initially 1,000). A page with more visible matches carries an HTTP `Link: <...>; rel="next"` header containing the opaque `cursor`. Follow that URI, including its filters and inclusions. The last page has no next link. Bookmarks are scoped to the session and query and expire when the RedDB process restarts. Each page reads current data. Keyed collections sort by application key, documents by RedDB item order, and time-series windows by timestamp with an item-key tiebreaker.

Both settings are integer content keys in `red.config`. An operator can change them on the running database. For example:

```sql
SET CONFIG rest.pagination.max_size = 500;
SET CONFIG rest.pagination.default_size = 50;
```

Each list request uses the current database settings. The default must be between 1 and the maximum. Invalid or unavailable configuration returns 503. A client limit outside the configured range returns 400.

`include` accepts one or more comma-separated relationship names from the resource being returned, for lists and single items. A to-one relation returns an object or `null`; a to-many relation returns an array, including `[]` when there are no visible matches. The caller needs read access to each collection involved. RLS applies to the parent, association and target. RedDB expands only the returned page and batches related reads across its rows.

Embedded relations support one hop and up to 25 visible children per parent. A larger expansion returns HTTP 422. Its relationship route, for example `/rest/v1/leads/L99/tags?limit=100`, supports independent pagination. RedDB batches expansions in groups of 25 parents and bounds work scanning filtered or invisible associations.

## Cache

The demo enables `rest.cache.enabled` with `--enable-rest`. Repeat the first paginated request in the playground to see its cache status. A `hit` means all table reads reused results after live authorization. A `partial` means some reads ran again. A `miss` means lookups found no reusable result, and `bypass` means the request performed no cache lookup.

The engine tracks each read of a parent, target or association table independently. The key includes the identity, tenant, fields, bound filter, effective row policy, ordering and page size. The native `runtime.result_cache.ttl_seconds` and `runtime.result_cache.capacity_entries` settings control retention. A result larger than 64 KiB of retained memory is served live. Models other than plain tables, tables with TTL or retention, unsupported policy expressions and reads requiring historical visibility also run live.

The `reports` resource publishes the native `daily_reports` namespace. Choose the sales session and put `{"value":"UmVkREI=","ttl_ms":30000}` at `/rest/v1/reports/hoje`. GET returns the base64 value and remaining lifetime. Switching tenants, deleting the key or waiting for expiry lets you observe a miss with `"value":null`. These operations share the namespace and data with `/v1/cache/ns/daily_reports/hoje`. The collection route accepts URL-safe key segments up to 100 bytes and JSON write bodies up to 8 KiB.

### Multi-tenant release benchmark

```sh
cargo build --locked --release --bin red
python examples/rest-collections/benchmark.py --red target/release/red --output results.json
```

On Windows, pass `target/release/red.exe`. The benchmark provisions eight tenants with 64 leads each and reads `/rest/v1/leads/L42?include=form,tags` under eight separate reader sessions. Each tenant uses the same lead and form IDs. Its email, form name and tag labels identify the expected response. Each timed response is compared with the bytes of its independently verified tenant payload.

Each client keeps an HTTP/1.1 connection and sends the next request after the previous one completes, including after a refusal. The default sweep uses 1, 4, 8, 16, 24 and 32 clients, with three ten-second runs for each cache mode and concurrency. Warm-up runs outside the timer. The order alternates across rounds. The report pools latencies for successful requests to compute p95 and divides successful requests by measured wall time, including the final in-flight requests. Each run also records refusal counts and cache headers.

On December 2, 2026, the RedDB 1.46.0 release binary ran on a shared Windows 11 workstation with a Ryzen 5 3600 (6 cores / 12 threads). The load generators ran on the same host. The two modes used identical sessions, indexes and data, with the REST rate limit disabled and the native admission limits intact.

| Concurrent clients | Successful req/s, off | p95 ms, off | Successful req/s, on | p95 ms, on | HTTP 503 %, off / on |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 50 | 26.9 | 1,024 | 1.4 | 0 / 0 |
| 4 | 86 | 64.0 | 3,163 | 1.7 | 0 / 0 |
| 8 | 88 | 120.5 | 5,209 | 2.1 | 0 / 0 |
| 16 | 89 | 247.4 | 6,049 | 4.9 | 0 / 0 |
| 24 | 82 | 345.4 | 5,341 | 8.1 | 97.93 / 9.91 |
| 32 | 60 | 474.0 | 3,556 | 13.7 | 99.53 / 72.98 |

The highest measured throughput without refusals occurred at 16 clients in both modes. At 24 clients the execution queue filled. At 32 clients the global HTTP admission limit also refused work. The server reported 12 active execution slots, 12 queue slots and 24 HTTP handlers. [All 36 measured runs](https://github.com/reddb-io/reddb/blob/a125f50845650ce0dd3e9c05cf9833da17a5a037/bench/results/rest-collections-release-2026-12-02.json)

A fresh instance at 16 clients ran for 60 seconds per mode with zero refusals. It served **93 successful req/s at 212.94 ms p95** with the cache off and **2,888 successful req/s at 5.85 ms p95** with the cache on. Of the 173,721 successful cache-enabled reads, 171,321 were full hits, 404 partial hits and 1,996 misses. To repeat this measurement, add `--clients 16 --seconds 60 --rounds 1` to the benchmark command. [Sustained results](https://github.com/reddb-io/reddb/blob/a125f50845650ce0dd3e9c05cf9833da17a5a037/bench/results/rest-collections-release-2026-12-02-sustained.json)

### Public POST benchmark

```sh
cargo build --locked --release --bin red
python examples/rest-collections/benchmark_visitor.py --red target/release/red --output visitor-results.json
```

Use `target/release/red.exe` on Windows. The benchmark posts to `/rest/v1/leads` without credentials. Eight tenants each have one open form. Every round starts each workload on a fresh file-backed database with the same seeded addresses per tenant. The new workload sends a different address for every request to a form. The duplicate workload replays each seeded address once. Different tenants receive the same address sequence.

The benchmark enables the visitor IAM and row policies, tenant-scoped INSERT events, and both native KV rate counters. Each counter allows one million submissions per minute on this disposable instance. Clients use persistent HTTP/1.1 connections with one request outstanding each. Setup, warm-up and authenticated inspection take place outside the timer. The report pools successful latencies for p95 and divides the number of empty HTTP 201 receipts by elapsed wall time for throughput. It records refusals separately and verifies the resulting leads and original IDs through each tenant's own read session.

RedDB 1.46.0 at commit `4e412b37f` ran on a shared Windows 11 workstation with a Ryzen 5 3600. The server and client shared the host. Each cell combines three runs of 1,024 POSTs, evenly distributed across the eight tenants.

| Concurrent clients | New email req/s | New email p95 (ms) | Duplicate req/s | Duplicate p95 (ms) |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 18.28 | 84.5 | 24.40 | 76.2 |
| 8 | 46.34 | 311.8 | 41.09 | 393.7 |
| 16 | 40.25 | 638.5 | 51.38 | 478.8 |

All 18,432 measured submissions received an empty 201. The new workload added 9,216 leads, and the duplicate workload preserved every seeded row and ID. A preliminary series stopped on a warm-up timeout before its second round. The table uses the complete subsequent series. [All 18 measured runs](https://github.com/reddb-io/reddb/blob/a125f50845650ce0dd3e9c05cf9833da17a5a037/bench/results/rest-visitor-release-2026-12-02.json)

## Validation and deletion

Errors have a JSON body with an `error` string. Malformed JSON, a non-object body, invalid native email values and invalid query parameters return 400. A well-formed JSON object with missing, extra or unsupported mutation fields returns 422. A rejected uniqueness constraint on INSERT returns 409. The HTTP checks exercise a real composite unique constraint on tenant, form and email in their disposable fixture. Applications choose their own uniqueness rules.

`DELETE /rest/v1/leads/{id}` physically deletes the matching visible row. The default and `Prefer: return=minimal` return 204 with an empty body. To request its last published values, use:

```http
DELETE /rest/v1/leads/{id}
Prefer: return=representation
```

This returns 200 with the fields `id`, `form_id`, `email` and `status` from the native `DELETE ... RETURNING`. RedDB checks read access to those fields before deleting. Successful explicit preferences are echoed in `Preference-Applied`. An absent or tenant-hidden row returns 404, including on a repeat delete.

## Executable contracts

| Model | Example route | Behavior |
| --- | --- | --- |
| Table | `GET /rest/v1/forms/site/leads?status=eq.new` | Read the authorized parent, then its visible leads. The reverse route is `/leads/L42/form`. |
| Table | `POST /rest/v1/leads` | RedDB checks INSERT and validates the Email column. RedDB generates an application UUID and fixes the initial status. |
| Table | `PATCH` or `DELETE /rest/v1/leads/{id}` | Edit status or physically delete one visible row using the caller's native permissions. |
| Association table | `GET /rest/v1/leads/L42/tags` | Read visible bridge keys, then read the visible targets in one bounded batch. Also supports `/tags/vip/leads`. |
| Document | `GET /rest/v1/leads/L42/notes` | Match a table key to a top-level JSON field on a document. |
| Time series | `GET /rest/v1/forms/site/visits?from_ns=100&until_ns=200` | Match the form key to a metric, bound the half-open time window to one day, and enforce RLS on the point's tenant tag. |
| KV | `GET /rest/v1/settings/language` | Read a shared project setting by its native string key. Sales identities have read permission. |
| Cache | `PUT /rest/v1/reports/hoje` | Store bytes in the active tenant's published cache namespace with an optional TTL. GET fetches the entry and DELETE invalidates the key. |
| Queue | `POST /rest/v1/crm/deliveries`, `POST /rest/v1/crm/deliveries/{message_id}/ack` | Reserve and acknowledge native deliveries. The CRM collection receives INSERT events in the current tenant's queue. |

## Contracts to explore next

| Model | Possible request | Semantics to establish before enabling it |
| --- | --- | --- |
| Graph | `GET /rest/v1/network/nodes/{label}/neighbors?edge=owns` | One directed hop by a public node label. Apply node, edge and destination policies before returning neighbors. Cap fan-out. |
| Vector | `POST /rest/v1/embeddings/search` | Rank visible vectors with a bounded top-k. Resolve matched application keys under destination policies. |
| Vault | An authorized server-side operation references a secret alias | Secret access is a separate capability. Publish an authorized operation or metadata projection. Generic traversal must never reveal secret values. |

## Scope

The publication explicitly describes the relationships. The fixture encodes the two immutable intake forms and their tenants in a native collection CHECK constraint. Changing form ownership in this demo requires updating that constraint.

Reads across collections issue bounded statements under the same request identity, each with its own read snapshot. Filtered bulk writes, soft deletion and shared response caching are outside this slice.

The local browser holds five disposable sessions so a developer can switch identities. The bootstrap administrator is used exclusively for setup.
