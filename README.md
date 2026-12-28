<img src="./docs/readme/hero.svg" width="100%" alt="RedDB, a multi-model database written in Rust. Run it embedded, in the browser or on a server.">

<p align="center">
  <strong>One file. One engine. One query language.</strong><br>
  <a href="https://docs.reddb.io/lab/"><strong>Try SQL</strong></a> &nbsp;·&nbsp;
  <a href="https://docs.reddb.io/">Docs</a> &nbsp;·&nbsp;
  <a href="https://docs.reddb.io/guide/drivers/">Drivers</a> &nbsp;·&nbsp;
  <a href="https://github.com/reddb-io/reddb/releases">Releases</a>
</p>

## Quick start

RedDB can join a **table** with a **JSON document** in one SQL query. Try it on the airport directory
to find the meeting points for arriving passengers in Lisbon and Madrid.

Open the [airport examples](https://docs.reddb.io/guide/collection-models/airports/#airport-tables),
run the first example and download the sample when prompted. Choose **Edit SQL**, paste the query and select **Run query**.

```sql
SELECT code, city,
  g.guide.arrival.meeting_point
    AS desk
FROM flight_airports a
JOIN airport_guides g
  ON g.airport_code = a.code
WHERE a.code IN ('LIS', 'MAD')
ORDER BY a.code
```

<img src="./docs/readme/join.svg" width="100%" alt="Joining flight_airports.code to airport_guides.airport_code returns LIS, Lisbon, Blue desk and MAD, Madrid, Orange desk.">

You should see **Blue desk** for Lisbon and **Orange desk** for Madrid. Try replacing `MAD` with `FCO` to look up Rome.

<details>
<summary><strong>Run the same query locally with Node.js</strong></summary>

With Node.js 22 or later, save this as `airports.mjs`. The SDK opens a fresh in-memory database on each run.
The SDK binds values on each `db.query(sql, values)` call. The first value goes to `$1`, the second
to `$2`, and so on. Keep the placeholders unquoted and pass the values separately.

```js
import { connect } from '@reddb-io/sdk'

const db = await connect('memory://')
try {
  await db.query('CREATE TABLE flight_airports (code TEXT PRIMARY KEY, city TEXT)')
  await db.query(`INSERT INTO flight_airports (code, city)
    VALUES ($1, $2), ($3, $4)`, ['LIS', 'Lisbon', 'MAD', 'Madrid'])

  await db.query('CREATE DOCUMENT airport_guides')
  await db.query(`INSERT INTO airport_guides DOCUMENT VALUES
    ({"airport_code":"LIS","guide":{"arrival":{"meeting_point":"Blue desk"}}}),
    ({"airport_code":"MAD","guide":{"arrival":{"meeting_point":"Orange desk"}}})`)

  const { rows } = await db.query(`
    SELECT code, city,
      g.guide.arrival.meeting_point
        AS desk
    FROM flight_airports a
    JOIN airport_guides g
      ON g.airport_code = a.code
    WHERE a.code IN ($1, $2)
    ORDER BY a.code
  `, ['LIS', 'MAD'])
  console.table(rows)
} finally {
  await db.close()
}
```

```sh
npm install @reddb-io/sdk
node airports.mjs
```

</details>

## Eight collection models

Choose a [model](https://docs.reddb.io/guide/collection-models/) for each collection. A flight planner can use all eight in the same database.

| Model | Flight planner example |
| --- | --- |
| [Table](https://docs.reddb.io/guide/collection-models/tables/) | Join airport codes to cities and countries. |
| [Document](https://docs.reddb.io/guide/collection-models/documents/) | Keep each airport’s arrival guide in its original JSON shape. |
| [Graph](https://docs.reddb.io/guide/collection-models/graphs/) | Find the cheapest route, even if it takes an extra flight. |
| [Vector](https://docs.reddb.io/guide/collection-models/vectors/) | Rank destinations by similarity to a trip description. |
| [Key–value](https://docs.reddb.io/guide/collection-models/key-value/) | Look up a country name by its two-letter code. |
| [Time series](https://docs.reddb.io/guide/collection-models/time-series/) | [Track fares from Rio to London](https://docs.reddb.io/types/flight-fares/) over time. |
| [Stream](https://docs.reddb.io/guide/collection-models/streams/) | Replay the gate changes for a flight. |
| [Queue](https://docs.reddb.io/guide/queues/) | Distribute passenger notifications among workers. |

[<img src="./docs/readme/routes.svg" width="100%" alt="Compare Lisbon to Rome flights in the route planner. LIS to FCO costs €160. LIS to MAD to CIA costs €40 plus €55.">](https://docs.reddb.io/lab/route-selection/)

In the [route planner](https://docs.reddb.io/lab/route-selection/), **BFS** picks the direct flight.
**Dijkstra** finds a cheaper route through Madrid for €95. Change the direct fare to see when the two algorithms agree.

## Get a cited answer with `ASK`

<img src="./docs/readme/ask.svg" width="100%" alt="ASK uses the Lisbon arrival guide to answer a question about the meeting point. The citation links the Blue desk answer to its source.">

Ask a question about your records in plain language. For a factual lookup, the model proposes
a read-only query. RedDB runs it with your permissions and sends the results to the model for
a cited answer. The provider can receive your question, schema details and selected data.

With Ollama running locally, set `REDDB_AI_MODEL` to the name of an installed chat model before
starting RedDB. On a database with the airport guides, try this statement.

```sql
ASK 'Where do we meet at LIS?'
USING ollama
```

To ask the same question in the [Node.js example](#quick-start), add these lines after
`console.table(rows)` in `airports.mjs` and run it again.

```js
const question =
  'Where do we meet at LIS?'
const result = await db.query(
  'ASK $1 USING ollama',
  [question]
)
console.log(result.answer)
console.log(result.sources_flat)
```

Look for **Blue desk** in the answer. A citation such as `[^1]` points to `result.sources_flat[0]`,
where you can check the record behind the answer.

To preview the first proposed action, use `ASK $1 USING ollama PLAN`. RedDB still calls the model,
then stops before executing the action or generating an answer.
See the [ASK reference](./docs/legacy/query/search-commands.md#ask) and [provider setup](./docs/legacy/guides/ai-providers.md).

## Choose a deployment

Start with who needs to share the data and where it should live between runs.

| Deployment | When to use it |
| --- | --- |
| [Embedded](https://docs.reddb.io/guide/embedded/) | One app owns the database. Use `memory://` for a test or `file:///` with an absolute path to keep data on disk. |
| [Browser](https://docs.reddb.io/guide/embedded/#browser) | Run RedDB in a WebAssembly worker. Saved files stay local to the site and browser profile. |
| [Server](https://docs.reddb.io/guide/server/) | Several clients share one database over the network. The server owns the files. |
| [Primary and replicas](https://docs.reddb.io/guide/server/#primary) | Spread reads across replicas. Use the primary for writes and for reads that must see the latest write. |
| [Cluster](https://docs.reddb.io/guide/cluster/) | Split a collection into ranges with different writers. Keep multi-writer clusters on a private network because they lack login support. |
| [Serverless](https://docs.reddb.io/guide/serverless/) | Stop compute between runs. A new writer restores data from remote storage using the same database key. |

For managed hosting, create a database on [RedDB Cloud](https://reddb.io/).
Check [driver support](https://docs.reddb.io/guide/drivers/#coverage) for your deployment.

### Start a local server

<img src="./docs/readme/server.svg" width="100%" alt="The red connect client talks to red server on 127.0.0.1 port 5050. The server stores data in flights.rdb.">

[Install the CLI](https://docs.reddb.io/guide/getting-started/#install) and run this in an empty directory.
Leave the server running.

```sh
red server --path ./flights.rdb --bind 127.0.0.1:5050
```

In a second terminal, check the connection. You should get one record with `code` set to `LIS`.

```sh
red connect --query "SELECT 'LIS' AS code" 127.0.0.1:5050
```

Press **Ctrl+C** in the first terminal to stop the server.

**Prepared statements.** Add `--pg-bind 127.0.0.1:5432` to the server command to enable the
[PostgreSQL listener](https://docs.reddb.io/guide/postgresql/#pgx). With Go’s `pgx` driver, call
`conn.Prepare(ctx, name, sql)` once on a connection, then reuse that name with
`conn.Query(ctx, name, value1, value2)` to bind new values to `$1` and `$2`.

Running [RedDB in Docker](https://docs.reddb.io/guide/server/#container)? Mount a persistent volume at `/data`.

For a [cold backup](./docs/legacy/operations/backup.md), **stop the server and copy the entire data directory**.
The files beside the `.rdb` file can contain the newest writes.

## Build with RedDB

- **Embedded** · [Rust client](./crates/reddb-client/) · [JavaScript SDK](./drivers/js/) · [WebAssembly](./packages/browser/)
- **Server** · [RedWire, HTTP and gRPC](https://docs.reddb.io/guide/drivers/) · [PostgreSQL clients](https://docs.reddb.io/guide/postgresql/)
- **Agents** · [MCP tools](./packages/mcp/) · [ACP sessions with ASK](./docs/legacy/api/acp.md)

### Reference

- [SQL and functions](https://docs.reddb.io/reference/) · [Column types](https://docs.reddb.io/types/) · [Migrations](./docs/legacy/migrations/overview.md) · [Indexes](./docs/legacy/query/make-queries-fast.md)
- [Engine internals](https://docs.reddb.io/engine/) · [Historical benchmarks](./docs/legacy/perf/wins.md) · [Known issues](./docs/legacy/reference/limitations.md#known-issues)

<details>
<summary><strong>Feature support by protocol and driver</strong></summary>

<!-- contract-matrix:begin -->
## Public-surface support

> Generated from [`docs/legacy/conformance/public-surface-contract-matrix.json`](/docs/legacy/conformance/public-surface-contract-matrix.json) by `scripts/gen-docs-from-matrix.mjs`. Do not edit between the markers by hand — run `node scripts/gen-docs-from-matrix.mjs --write`. The matrix is the source of truth; this block can never claim more than it, and CI (`docs-matrix`) fails on drift.
>
> Every public RedDB promise and the status of each public surface that offers it.

| Promise | sql | http | redwire | grpc | driver_helpers |
| --- | --- | --- | --- | --- | --- |
| **PSC-001** — RedDB is one multi-model database (tables, graph, KV, timeseries, probabilistic, vector, queue, documents) backed by a single file. | ✅ supported | ✅ supported | ✅ supported | ✅ supported | ✅ supported |
| **PSC-002** — MATCH supports node, edge, label, property, and LIMIT projections. | ✅ supported | ✅ supported | ⚠️ partial | ⚠️ partial | ✅ supported |
| **PSC-003** — GRAPH algorithms accept semantic identifiers, limits, ordering, and return stable rich rows. | ✅ supported | ✅ supported | ❌ unsupported | ❌ unsupported | ❌ unsupported |
| **PSC-004** — INSERT creates rows, documents, and native timeseries points. | ✅ supported | ✅ supported | ⚠️ partial | ✅ supported | ✅ supported |
| **PSC-005** — HLL/SKETCH/FILTER expose write and read commands for cardinality, frequency, and membership. | ⚠️ partial | ❌ unsupported | ❌ unsupported | ❌ unsupported | ⚠️ partial |
| **PSC-006** — Timeseries stores timestamped metrics with tags and supports query/readback. | ✅ supported | ⚠️ partial | ❌ unsupported | ❌ unsupported | ⚠️ partial |
| **PSC-007** — Documents are first-class: create, read, update, delete, and SQL analytics over JSON. | ✅ supported | ✅ supported | ❌ unsupported | ✅ supported | ✅ supported |
| **PSC-008** — KV helpers expose get/put/delete; get of a missing key returns null, delete reports affected. | ✅ supported | ❌ unsupported | ❌ unsupported | ✅ supported | ✅ supported |
| **PSC-009** — Queue helpers expose create/push/peek/pop/len/purge with FIFO semantics; empty pop is not an error. | ✅ supported | ❌ unsupported | ❌ unsupported | ❌ unsupported | ✅ supported |
| **PSC-010** — Transactions are imperative (begin/commit/rollback) plus a run(callback) form; empty SQL rejects with INVALID_ARGUMENT. | ✅ supported | ❌ unsupported | ❌ unsupported | ✅ supported | ✅ supported |
| **PSC-011** — SQL aggregate, projection, expression, and mutation behaviour matches ordinary SQL expectations where advertised. | ✅ supported | ✅ supported | ⚠️ partial | ⚠️ partial | ✅ supported |
| **PSC-012** — Server transports expose the same query contract as embedded (HTTP, RedWire, gRPC parity). | ✅ supported | ✅ supported | ✅ supported | ✅ supported | ✅ supported |
| **PSC-013** — Official drivers implement the SDK Helper Spec v1.0 conformance suite (all 22 §12 case IDs). | ❌ unsupported | ❌ unsupported | ❌ unsupported | ✅ supported | ✅ supported |
| **PSC-014** — ASK / SEARCH semantic surfaces return ranked results with stable shape. | ✅ supported | ⚠️ partial | ❌ unsupported | ❌ unsupported | ⚠️ partial |

_Status legend: ✅ supported · ⚠️ partial (known gaps) · ❌ unsupported._
<!-- contract-matrix:end -->

</details>

## Contributing

See the [development checks](./.github/workflows/README.md) and [Rust style guide](./STYLE.md).
[Report a bug](https://github.com/reddb-io/reddb/issues/new) or follow the [security policy](./SECURITY.md)
to report a vulnerability privately.

## License

RedDB is source-available under the [Business Source License 1.1](./LICENSE).
The grant permits internal use and self-hosting for your organization’s own data.
Offering a Database Service as defined in the license requires a commercial license.
Each version converts to AGPLv3 on June 22, 2030 or the fourth anniversary of its first public release, whichever comes first.
