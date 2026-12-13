# Reconcile one note after working offline

[offline-notes.js](offline-notes.js) is application code. Copy it into the
application alongside the Browser SDK. It uses parameterized SQL against two
connections. The local connection owns an OPFS file for a single account and
server. The remote connection uses `@reddb-io/client` over HTTPS with the
current user's credentials. Configure authorization and row-level policies
on the server before making the data accessible. Never reuse the file across
accounts. A revoked permission cannot erase an existing offline copy.

The example edits existing notes. The server provides this table and assigns
a fresh, unique revision to every change. Every other writer must follow the
same convention. Keep tombstones until all offline copies have reconciled.

```sql
CREATE TABLE notes (id TEXT PRIMARY KEY, revision TEXT NOT NULL, body TEXT)
PARTITION BY HASH (id);
```

Start with a note the current user may read. `remote` is an authenticated
RedDB HTTP connection and `local` is the result of `connect('file:///...')`
from `@reddb-io/browser`. Close both connections when leaving the session.

```js
import { prepareNotes, syncNote, readNote, editNote, resolveNote } from './offline-notes.js'

await prepareNotes(local)
await syncNote(local, remote, 'one')
const original = await readNote(local, 'one')

// This call needs only the local file.
await editNote(local, original, 'My offline text')

// Reconnect later using the same account.
const result = await syncNote(local, remote, 'one')
if (result.status === 'conflict') {
  // Show both bodies. The application supplies chooseText and handles cancellation.
  const body = await chooseText(result.draft.body, result.server.body)
  if (body !== undefined) {
    await resolveNote(local, result, body)
    const retry = await syncNote(local, remote, 'one')
    // Another writer can change the server again. Keep any new conflict visible.
    if (retry.status === 'conflict') showConflict(retry)
  }
}
```

The local row stores the last acknowledged revision and the latest draft
together. A write changes the draft and its revision atomically. Multiple
offline edits to the same note coalesce. A null body explicitly marks a
deletion. Missing or inaccessible remote rows leave local intent untouched.

On reconnect the example updates only the selected ID and only if its server
revision still matches the base. A lost acknowledgement can be retried.
An identical revision and body acknowledge the write. Different revisions
preserve both versions for the user. A stale local view must be reloaded.
There is no background polling, physical backup transfer, multi-row change
feed or general replication protocol.

## Verify

After building the browser package, run the following from the repository
root. The first command uses three isolated in-memory WASM sessions. The
second also starts three disposable, loopback-only server processes with a
replication factor of three and quorum commits. Use an absolute path to the
native release binary.

```sh
node --test packages/browser/test/offline-notes.test.mjs
REDDB_WASM_CLUSTER_BIN=/absolute/path/to/red node --test packages/browser/test/offline-notes.test.mjs
```

The local cluster fixture disables authentication and uses synthetic notes.
It checks reconciliation across HTTP endpoints. It does not qualify production
authorization, failover or cross-tenant isolation.
