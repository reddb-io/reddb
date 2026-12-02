# REST collections playground

Run a disposable RedDB 1.45 instance and a loopback HTTP adapter with Python 3.10 or later. The adapter forwards each request using the caller's RedDB session. The temporary database contains synthetic records for Acme and Orbit.

```sh
python examples/rest-collections/demo.py --open
python examples/rest-collections/demo.py --check
```

Use `--red /path/to/red` to select a binary. The launcher prints the path to a private local HTML file that opens the playground with its disposable sessions. Ctrl+C stops both servers and removes the file and temporary database.

## Try the workflow

1. Select **Acme · captação** and **Cadastrar lead**. A successful POST returns 201 with an empty body. Listing leads with that session returns 403.
2. Switch to **Acme · vendas**. List the new leads for the site form, copy an application key and try editing its status. **Orbit · vendas** gets 404 when requesting that Acme lead.
3. Open the seeded lead's form, documents and tags. Open the form's visits for a time window. The demo includes an invisible document, association and time-series point to exercise destination and bridge policies.
4. Select **Acme · worker** and reserve an event. Read its application key in `payload.after.id`. Confirm the delivery with the ACK example, then reserve again.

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

Reads across collections issue bounded statements under the same token. They do not promise a shared snapshot across those statements. Each result or association is capped at 25 items and larger results return an explicit error. Cursor pagination, filtered bulk writes, soft deletion and shared response caching are outside this slice. The prototype measures correctness, not throughput.

The local browser holds four disposable sessions so a developer can switch identities. The bootstrap administrator is only used for setup and is never handed to the adapter or browser.
