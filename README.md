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

Run the join locally with either client. Both examples create a fresh in-memory database with
two airports. In the join, `$1` takes `LIS` and `$2` takes `MAD`. Leave the placeholders unquoted.

<details>
<summary><strong>TypeScript · @reddb-io/sdk</strong></summary>

Save this as `airports.mts`. [Node.js 22.18 or later](https://nodejs.org/api/typescript.html) can run it directly.

```ts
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

  const codes: [string, string] = ['LIS', 'MAD']
  const { rows } = await db.query(`
    SELECT code, city,
      g.guide.arrival.meeting_point
        AS desk
    FROM flight_airports a
    JOIN airport_guides g
      ON g.airport_code = a.code
    WHERE a.code IN ($1, $2)
    ORDER BY a.code
  `, codes)
  console.table(rows)
} finally {
  await db.close()
}
```

```sh
npm install @reddb-io/sdk
node airports.mts
```

</details>

<details>
<summary><strong>Rust · reddb-io-client</strong></summary>

Create a project with the embedded client.

```sh
cargo new airports
cd airports
cargo add reddb-io-client
```

Replace `src/main.rs` with the following code and run `cargo run`. On Windows with MSVC, set
`$env:LINK = "$env:LINK /STACK:8388608"` in PowerShell before the first build to give the debug
executable an 8 MiB stack.

```rust
use reddb_client::{RowFormat, embedded::EmbeddedClient, format_query_result};

fn main() -> reddb_client::Result<()> {
    let db = EmbeddedClient::in_memory()?;
    db.query("CREATE TABLE flight_airports (code TEXT PRIMARY KEY, city TEXT)")?;
    db.query_with(
        "INSERT INTO flight_airports (code, city) VALUES ($1, $2), ($3, $4)",
        ["LIS", "Lisbon", "MAD", "Madrid"],
    )?;

    db.query("CREATE DOCUMENT airport_guides")?;
    db.query(
        r#"INSERT INTO airport_guides DOCUMENT VALUES
        ({"airport_code":"LIS","guide":{"arrival":{"meeting_point":"Blue desk"}}}),
        ({"airport_code":"MAD","guide":{"arrival":{"meeting_point":"Orange desk"}}})"#,
    )?;

    let codes = ["LIS", "MAD"];
    let result = db.query_with(
        "SELECT code, city, g.guide.arrival.meeting_point AS desk
         FROM flight_airports a
         JOIN airport_guides g ON g.airport_code = a.code
         WHERE a.code IN ($1, $2)
         ORDER BY a.code",
        codes,
    )?;
    let table = format_query_result(&result, RowFormat::Table);
    print!("{}", String::from_utf8_lossy(&table));
    db.close()
}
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

Look for **Blue desk** in the `answer` field. A citation such as `[^1]` points to the first
entry in `sources_flat`, where you can check the record behind the answer.

<details>
<summary><strong>TypeScript · ASK with @reddb-io/sdk</strong></summary>

Add this after `console.table(rows)` in the [TypeScript example](#quick-start) and run it again.

```ts
const question = 'Where do we meet at LIS?'
const result = await db.query('ASK $1 USING ollama', [question])
if ('answer' in result && 'sources_flat' in result) {
  console.log(result.answer)
  console.log(result.sources_flat)
}
```

</details>

<details>
<summary><strong>Rust · ASK with reddb-io-client</strong></summary>

Add this before `db.close()` in the [Rust example](#quick-start) and run it again.
The Rust client returns the answer and the JSON source list as fields in the first row.

```rust
use reddb_client::ValueOut;

let question = "Where do we meet at LIS?";
let result = db.query_with("ASK $1 USING ollama", [question])?;
for (name, value) in result.rows.iter().flatten() {
    if let ("answer" | "sources_flat", ValueOut::String(text)) = (name.as_str(), value) {
        println!("{name}: {text}");
    }
}
```

</details>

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

To reuse a **prepared statement**, restart the server with `--pg-bind 127.0.0.1:5432` added to
the command above. Each example uses the [PostgreSQL listener](https://docs.reddb.io/guide/postgresql/)
to insert two routes into `demo_routes` on one connection.

<details>
<summary><strong>TypeScript · Named queries with pg</strong></summary>

Run `npm install pg`, save this as `routes.mts` and run `node routes.mts`.
For type checking, also run `npm install -D @types/pg`.
The [pg driver](https://node-postgres.com/features/queries#prepared-statements) prepares
the statement on the first call and reuses its name on the second.

```ts
import { Client } from 'pg'

const client = new Client({
  connectionString: 'postgres://reddb@127.0.0.1:5432/reddb'
})
await client.connect()
try {
  await client.query(
    'CREATE TABLE IF NOT EXISTS demo_routes (origin TEXT, destination TEXT)'
  )
  const addRoute = (from: string, to: string) => client.query({
    name: 'add-route',
    text: 'INSERT INTO demo_routes (origin, destination) VALUES ($1, $2)',
    values: [from, to]
  })
  await addRoute('LIS', 'MAD')
  await addRoute('MAD', 'FCO')
} finally {
  await client.end()
}
```

</details>

<details>
<summary><strong>Rust · prepare() with postgres</strong></summary>

In a new Cargo project, run `cargo add postgres`, replace `src/main.rs` with this code and run
`cargo run`. The [postgres client](https://docs.rs/postgres/latest/postgres/struct.Client.html#method.prepare)
returns a statement you can pass to `execute` with different values.

```rust
use postgres::{Client, NoTls};

fn main() -> Result<(), postgres::Error> {
    let url = "postgres://reddb@127.0.0.1:5432/reddb";
    let mut client = Client::connect(url, NoTls)?;
    let schema = "CREATE TABLE IF NOT EXISTS demo_routes (origin TEXT, destination TEXT)";
    client.batch_execute(schema)?;

    let sql = "INSERT INTO demo_routes (origin, destination) VALUES ($1, $2)";
    let add_route = client.prepare(sql)?;
    client.execute(&add_route, &[&"LIS", &"MAD"])?;
    client.execute(&add_route, &[&"MAD", &"FCO"])?;
    Ok(())
}
```

</details>

After running either example, check the two new rows.

```sh
red connect --query "SELECT origin, destination FROM demo_routes" 127.0.0.1:5050
```

Running [RedDB in Docker](https://docs.reddb.io/guide/server/#container)? Mount a persistent volume at `/data`.

For a [cold backup](./docs/legacy/operations/backup.md), **stop the server and copy the entire data directory**.
The files beside the `.rdb` file can contain the newest writes.

### Choose when to initialize optional resources

`red server` and `red replica` use `adaptive` by default. A local server waits for
the first topology request before creating its topology graph. Nodes with peers
prepare it at startup. A stored vector artifact or cached AI answer prompts RedDB
to prepare the vector cache or AI HTTP client, respectively. No provider request
is sent during startup.

Use `--startup-policy eager` to prepare these resources and start the periodic
view scheduler at boot, or `--startup-policy lazy` to defer optional work.
Restored periodic views still run on schedule. The startup policy does not change
recovery, authorization, or the configured replication role. A node that
requests peer coordination needs at least one remote peer and a gRPC listener
or the shared port. Invalid peer settings stop startup.

The flag takes precedence over `REDDB_STARTUP_POLICY`, then the `startup.policy`
setting in the JSON file selected by `REDDB_CONFIG_FILE`. Module overrides take
precedence over the global policy. Restart to apply changes.

```json
{
  "startup": {
    "policy": "adaptive",
    "overrides": {
      "vector": "eager",
      "graph": "lazy",
      "ai": "lazy",
      "analytics": "lazy"
    }
  }
}
```

Here `analytics` controls the periodic materialized view scheduler.

### Measure server startup

Run `python scripts/bench/server-startup.py --binary target/release/red` on
Linux or Windows (with `psutil`) for three launches on disposable databases.
To compare two release builds on the same host, give each a distinct label.

```sh
python scripts/bench/server-startup.py \
  --binary ./baseline/target/release/red --label baseline \
  --compare-binary ./candidate/target/release/red --compare-label candidate \
  --warmup 1 --runs 6 --queries 500 --topology-graph
```

The benchmark discards one warmup per binary by default in paired mode and
none in single mode. Measured pairs alternate AB, BA. Each JSON line identifies
the pair by `run` and the binary by `label`, with `position` giving its launch
order in the pair. Every sample uses a separate database. Add `--reopen` to
bootstrap and stop each database before timing its restart.

`ready_ms` and `authenticated_select_ms` measure elapsed time from launch.
`login_ms` and `first_query_ms` isolate login and the first authenticated
`SELECT`. After idle sampling, `--queries 500` measures sequential HTTP
throughput and p99. Finally, `--topology-graph` times two authenticated
`GET /v1/topology/graph` calls and reports the node count, graph version and
observed cache status for each. Both calls can return `cold`.

## Build with RedDB

- **Embedded** · [TypeScript SDK](./drivers/js/) · [Rust client](./crates/reddb-client/) · [WebAssembly](./packages/browser/)
- **Server** · [RedWire, HTTP and gRPC](https://docs.reddb.io/guide/drivers/) · [PostgreSQL clients](https://docs.reddb.io/guide/postgresql/)
- **Agents** · [MCP tools](./packages/mcp/) · [ACP sessions with ASK](./docs/legacy/api/acp.md)

### Reference

- [SQL and functions](https://docs.reddb.io/reference/) · [Column types](https://docs.reddb.io/types/) · [Migrations](./docs/legacy/migrations/overview.md) · [Indexes](./docs/legacy/query/make-queries-fast.md)
- [Engine internals](https://docs.reddb.io/engine/) · [Historical benchmarks](./docs/legacy/perf/wins.md) · [Known issues](./docs/legacy/reference/limitations.md#known-issues)

<details>
<summary><strong>Feature support by protocol and driver</strong></summary>

<!-- contract-matrix:begin -->
## Public-surface support

> Generated from [`docs/legacy/conformance/public-surface-contract-matrix.json`](/docs/legacy/conformance/public-surface-contract-matrix.json) by `scripts/docs/gen-docs-from-matrix.mjs`. Do not edit between the markers by hand — run `node scripts/docs/gen-docs-from-matrix.mjs --write`. The matrix is the source of truth; this block can never claim more than it, and CI (`docs-matrix`) fails on drift.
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

Start with the [test guide](./tests/README.md), [development checks](./.github/workflows/README.md) and [Rust style guide](./STYLE.md).
Use the [Makefile](./Makefile) for common commands. The supporting scripts are grouped by [CI](./scripts/ci/), [release](./scripts/release/), [documentation](./scripts/docs/) and [benchmarking](./scripts/bench/).

[Report a bug](https://github.com/reddb-io/reddb/issues/new) or follow the [security policy](./SECURITY.md)
to report a vulnerability privately.

## License

RedDB is source-available under the [Business Source License 1.1](./LICENSE).
The grant permits internal use and self-hosting for your organization’s own data.
Offering a Database Service as defined in the license requires a commercial license.
Each version converts to AGPLv3 on June 22, 2030 or the fourth anniversary of its first public release, whichever comes first.
