# REST collections playground

Run the collections adapter with Python 3.10+ and RedDB 1.46.0. The demo starts a disposable application database for Acme and Orbit and a private RedDB instance for rate-limit counters.

```sh
python examples/rest-collections/demo.py --enable-rest --open
python examples/rest-collections/demo.py --check
```

Use `--red /path/to/red` to select a binary. The launcher prints the path to a private local HTML file that opens the playground with its disposable sessions. Ctrl+C stops the local servers and removes the temporary files.

## Enable REST per database

The collections API is off by default. The demo's `--enable-rest` option opts its disposable database in. To change a running database, use an authorized session on its native RedDB endpoint:

```sql
SET CONFIG rest.enabled = true;
```

`rest.enabled` is a boolean key in `red.config`. Set it to `false` to disable the API. The adapter checks it for each authenticated request to `/rest/v1/`, including relationship reads, writes and queue operations. A missing key or any value other than boolean `true` yields 404 before the operation runs. Changes apply to new requests. Collection and tenant policies still govern each operation when enabled.

## Authentication and rate limits

The playground logs in to the application database with `POST /auth/login` using `tenant_id`, `username` and `password`. RedDB issues an expiring session token. Clients send `Authorization: Bearer <token>` to the collections adapter, which forwards the credential to RedDB. Service clients can present a native API key in the same header. RedDB authenticates the principal and applies its policies and row-level access on every data operation.

RedDB 1.46 checks the credential's role on HTTP `POST /query`, which the adapter uses even for a REST GET. Provision these credentials with the native `write` role and use an explicit policy to restrict their collection actions (for example, `select` only). The demo uses this arrangement for its application sessions.

Set the quota and fixed UTC window in the application database. For example:

```sql
SET CONFIG rest.rate_limit.window_seconds = 60;
SET CONFIG rest.rate_limit.max_requests = 100;
```

The demo seeds a 60-second window and a quota of zero (off). When upgrading an existing demo database, initialize both integer keys and allow its REST principals to read them. A positive quota admits that many requests per authenticated tenant and username across all routes, sessions and API keys. Requests admitted to a route count even if its policy or input validation later rejects them. An excess request receives 429 and a `Retry-After` header in seconds before the operation runs. Invalid or unreadable quota configuration and counter-store failures return 503 when they prevent an admission decision.

Each metered request performs one atomic `KV INCR` on the counter writer. The key includes the window duration and UTC window number. RedDB refreshes the counter TTL to twice the window on increment. All replicas serving one application database must use the same private counter writer and synchronized clocks.

To use an existing writer, create the `rest_counters` KV collection and set `REDDB_REST_COUNTER_ORIGIN` and `REDDB_REST_COUNTER_TOKEN` on the adapter. On that separate database, provision a dedicated credential with role `write` and a policy allowing `select` and `insert` on `collection:rest_counters`. Use HTTPS for a remote origin. The browser receives only application credentials. The default demo and `--check` provision a local meter for you.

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

List bodies stay JSON arrays. The default page size is 25. Clients can set a positive integer `limit` up to the configured maximum (initially 1,000). A page with more visible matches carries an HTTP `Link: <...>; rel="next"` header containing the opaque `cursor`. Follow that URI, including its filters and inclusions. The last page has no next link. Bookmarks are scoped to the session and query and expire when the adapter restarts. Each page reads current data. Keyed collections sort by application key, documents by RedDB item order, and time-series windows by timestamp with an item-key tiebreaker.

Both settings are integer content keys in `red.config`. An operator can change them on the running database. For example:

```sql
SET CONFIG rest.pagination.max_size = 500;
SET CONFIG rest.pagination.default_size = 50;
```

Every list request reads both keys with the caller's session. Demo policies grant read access to these two keys. The default must be between 1 and the maximum. Invalid or unavailable configuration returns 503. A client limit outside the configured range returns 400.

`include` accepts one or more comma-separated relationship names from the resource being returned, for lists and single items. A to-one relation returns an object or `null`; a to-many relation returns an array, including `[]` when there are no visible matches. The caller needs read access to each collection involved. RLS applies to the parent, association and target. The adapter expands only the returned page and batches related reads across its rows.

Embedded relations support one hop and up to 25 visible children per parent. A larger expansion returns HTTP 422. Its relationship route, for example `/rest/v1/leads/L99/tags?limit=100`, supports independent pagination. The adapter batches expansions in groups of 25 parents and bounds work scanning filtered or invisible associations.

## Validation and deletion

Errors have a JSON body with an `error` string. Malformed JSON, a non-object body, invalid native email values and invalid query parameters return 400. A well-formed JSON object with missing, extra or unsupported mutation fields returns 422. A rejected uniqueness constraint on INSERT returns 409. The HTTP checks exercise a real composite unique constraint on tenant, form and email in their disposable fixture. Applications choose their own uniqueness rules.

`DELETE /rest/v1/leads/{id}` physically deletes the matching visible row. The default and `Prefer: return=minimal` return 204 with an empty body. To request its last published values, use:

```http
DELETE /rest/v1/leads/{id}
Prefer: return=representation
```

This returns 200 with the fields `id`, `form_id`, `email` and `status` from the native `DELETE ... RETURNING`. The adapter checks read access to those fields before deleting. Successful explicit preferences are echoed in `Preference-Applied`. An absent or tenant-hidden row returns 404, including on a repeat delete.

## Executable contracts

| Model | Example route | Behavior |
| --- | --- | --- |
| Table | `GET /rest/v1/forms/site/leads?status=eq.new` | Read the authorized parent, then its visible leads. The reverse route is `/leads/L42/form`. |
| Table | `POST /rest/v1/leads` | RedDB checks INSERT and validates the Email column. The adapter generates an application UUID and fixes the initial status. |
| Table | `PATCH` or `DELETE /rest/v1/leads/{id}` | Edit status or physically delete one visible row using the caller's native permissions. |
| Association table | `GET /rest/v1/leads/L42/tags` | Read visible bridge keys, then read the visible targets in one bounded batch. Also supports `/tags/vip/leads`. |
| Document | `GET /rest/v1/leads/L42/notes` | Match a table key to a top-level JSON field on a document. |
| Time series | `GET /rest/v1/forms/site/visits?from_ns=100&until_ns=200` | Match the form key to a metric, bound the half-open time window to one day, and enforce RLS on the point's tenant tag. |
| KV | `GET /rest/v1/settings/language` | Read a shared project setting by its native string key. Sales identities have read permission. |
| Queue | `POST /rest/v1/crm/deliveries`, `POST /rest/v1/crm/deliveries/{message_id}/ack` | Reserve and acknowledge native deliveries. The CRM collection receives INSERT events in the current tenant's queue. |

## Contracts to explore next

| Model | Possible request | Semantics to establish before enabling it |
| --- | --- | --- |
| Graph | `GET /rest/v1/network/nodes/{label}/neighbors?edge=owns` | One directed hop by a public node label. Apply node, edge and destination policies before returning neighbors. Cap fan-out. |
| Vector | `POST /rest/v1/embeddings/search` | Rank visible vectors with a bounded top-k. Resolve matched application keys under destination policies. |
| Vault | An authorized server-side operation references a secret alias | Secret access is a separate capability. Publish an authorized operation or metadata projection. Generic traversal must never reveal secret values. |
| Cache | Keyed reads with explicit TTL and invalidation policy | Cache reuse depends on the model, tenant, identity, policy and committed data versions. Queue deliveries and secret values cannot share generic response caching. |

## Scope

The relationship map in `api.py` stands in for future catalog FK metadata. Application keys and published fields are declared in this fixture. The forms are immutable while the demo is running, so a validated fixture map can check references for the insert-only identity. A production FK would have to validate every writer and concurrent parent changes inside the engine.

Reads across collections issue bounded statements under the same token, each with its own read snapshot. Filtered bulk writes, soft deletion and shared response caching are outside this slice.

The local browser holds four disposable sessions so a developer can switch identities. The bootstrap administrator is only used for setup and is never handed to the adapter or browser.
