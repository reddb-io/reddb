RedDB Browser ships with the native drivers under the same RedDB version.
The release workflow checks the packed engine on Node.js, Bun and Deno,
tests browser capabilities in Chromium, Firefox and WebKit, and runs the
Chromium session suite. The edge and offline examples run against the same
build. The standalone Browser workflow uploads a candidate without publishing.
Stable builds with Linux x64 also run two WASM clients against three local
members from the native release artifact before creating the GitHub release.

The package runs the embedded Rust driver in WebAssembly. Browser
applications can use the same JavaScript SDK and SQL engine as native embedded
clients. Open `memory://` for an in-memory session or `file:///example.rdb`
for a persistent database in the browser's origin-private file system.

```js
import { connect } from '@reddb-io/browser'

const db = await connect('file:///example.rdb')
try {
  await db.query('CREATE TABLE IF NOT EXISTS notes (id INTEGER, body TEXT)')
  await db.query('INSERT INTO notes (id, body) VALUES ($1, $2)', 1, 'hello')
  console.log((await db.query('SELECT COUNT(*) AS n FROM notes')).rows)
} finally {
  await db.close()
}
```

The native session supports joins, transactions, graph and vector queries,
time series with nanosecond timestamps, and the Blob Cache through `db.cache`.
Use `bigint` for nanosecond query parameters. Remote embedding requests
require the `allowProviderRequests` option and a configured provider.

`openEmbedded` exposes the embedded JSON-RPC session directly. Its
`initialSql` option runs when a database is first created. Applications
using `openDatabase` can continue to use its Vault, scoped inspection and
backup APIs. Close the current file owner before opening the same database
through another API.
