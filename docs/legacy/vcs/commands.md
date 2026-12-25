# Git for Data — Command Reference

Reference for the version control commands: the CLI and the SQL statements.
See [overview](./overview.md) for concepts and [walkthrough](./walkthrough.md)
for a tour.

---

## CLI: `red vcs <subcommand>`

**Stop the server first.** These commands open the database file themselves. While the
server runs, use the [SQL statements](#sql-statements).

Global flags accepted by every subcommand:

| Flag | Meaning |
|------|---------|
| `--path`, `-d` | Database file. Without it, each command starts with an empty database and keeps nothing. |
| `--connection`, `-c` | Connection id for workset scoping (default `1`). |
| `--json`, `-j` / `--output json` | Machine-readable output. |
| `--author`, `--email` | Author identity (commit / merge / cherry-pick / revert). Default `reddb@localhost`. |

### `red vcs commit <message>`

Create a commit on the current branch. It can be empty. With `-m`, the text after
`-m` is the message.

```bash
red vcs commit "initial" --author alice --email alice@example.com
red vcs commit "checkpoint" -m "monthly snapshot" --json
```

**JSON output**

```json
{"ok":true,"command":"vcs.commit","data":{
  "hash":"7a1ab1bb...",
  "height":0,
  "parents":[]
}}
```

### `red vcs branch <name> [--from <ref|hash>]`

Create a branch. Short names become `refs/heads/<name>`.

```bash
red vcs branch feature-x                     # from current HEAD
red vcs branch release --from main           # from main
red vcs branch hotfix --from 7a1ab1bb        # from commit hash
```

### `red vcs branches`

List every `refs/heads/*` ref with its target commit.

### `red vcs tag <name> [target]`

Create a tag. Short names become `refs/tags/<name>`.

```bash
red vcs tag v1.0 main
red vcs tag release-2026-04 --from 7a1ab1bb
```

### `red vcs tags`

List every `refs/tags/*`.

### `red vcs checkout <target>`

Switch the connection's HEAD to `target`. Accepts:

- Short branch name (`main`)
- `refs/heads/<name>` or `refs/tags/<name>`
- 64-hex commit hash (detached HEAD)

```bash
red vcs checkout feature-x
red vcs checkout refs/tags/v1.0
red vcs checkout 7a1ab1bb...                 # detached
```

### `red vcs merge <branch> [--ff-only|--no-ff] [-m msg]`

Merge `branch` into the current HEAD.

- Default strategy: fast-forward when possible, merge commit
  otherwise.
- `--ff-only`: fail if not fast-forward.
- `--no-ff`: always create a merge commit.

### `red vcs reset <target> [--mode soft|mixed|hard]`

Move the branch ref + workset base to `target`.

- `--mode soft` and `--mode mixed` (the default) move the branch and leave the data as it is.
- `--mode hard` also restores the data of that commit.

### `red vcs impact <base> <head> <select> --path <file>`

Compare one SELECT between two committed revisions. Branches, tags and commit
hashes use the same resolution as time-travel queries. The command opens the
database read-only and prints rows removed from or added to the result. Use
`--json` for structured output with commit hashes, row counts and affected
rows. A changed aggregate appears as a removed row and an added row.

```bash
red vcs impact main proposed "SELECT id FROM orders WHERE blocked = true ORDER BY id" --path orders.rdb
```

Use one versioned table and deterministic expressions. Any explicit LIMIT
requires ORDER BY and is capped at 1,000 rows. Use a unique order for stable
limited results. Results larger than 1,000 rows require a bounded query.
Repeated rows are compared by multiplicity. The comparison is between the two
selected snapshots. To review the outcome of a merge between diverged
branches, point the second revision at a commit that contains the proposed
merge.

### `red vcs log [--branch <ref>] [--limit N]`

Walk commit history in reverse topological order from `--branch`
(or HEAD if omitted).

```bash
red vcs log --branch main --limit 10
red vcs log --json | jq '.data'
```

### `red vcs status`

Show HEAD ref, HEAD commit, detached state for the current
connection.

### `red vcs lca <a> <b>`

Print the lowest common ancestor commit hash of two refs / hashes.
Prints `(no common ancestor)` on disjoint histories.

```bash
red vcs lca main feature-x
red vcs lca 7a1a... e3f...
```

### SQL: `ALTER TABLE ... SET VERSIONED = <bool>`

Runs the opt-in/out through the standard DDL path. Mirrors the
existing `SET APPEND_ONLY = ...` syntax:

```sql
ALTER TABLE users SET VERSIONED = true;
ALTER TABLE sessions SET VERSIONED = false;
```

Works retroactively: previously-inserted rows become visible via
`AS OF COMMIT` as long as the referenced commit's `xid` is still
pinned and the row versions are still in storage (they are by
default — VACUUM doesn't reclaim them until Phase 7.5 lands).

### `red vcs versioned [list|on|off|check] [collection]`

Manage per-collection opt-in. Collections are non-versioned by
default; only opt-in collections participate in merge, diff, and
AS OF.

```bash
red vcs versioned list                   # every opted-in name
red vcs versioned on users               # opt users in
red vcs versioned off sessions           # opt sessions out
red vcs versioned check users            # versioned? true/false
```

Internal `red_*` collections cannot be opted in (refused with
`cannot version internal collection`).

### `red vcs resolve <spec>`

Resolve any of these to a 64-hex commit hash:

- Full commit hash (returns as-is after existence check)
- Full ref (`refs/heads/main`, `refs/tags/v1.0`)
- Short branch name (`main`)
- Short commit hash prefix (≥ 4 chars, unique match)

```bash
red vcs resolve main
red vcs resolve 7a1a
red vcs resolve refs/tags/v1.0
```

---

## SQL statements

They work over HTTP (`POST /query`), RedWire and the drivers. There are no
separate HTTP endpoints for branches and commits.

| Statement | What it does |
|-----------|--------------|
| `ALTER TABLE users SET VERSIONED = true` | Turn on versions for a table |
| `SELECT collection, versioned FROM red.versioned` | List the collections with versions |
| `CHECKPOINT 'message' [AUTHOR 'Name <email>']` | Make a commit on the current branch |
| `SELECT hash, height, author_name, message FROM red.commits ORDER BY height DESC` | List the commits of the current branch |
| `CREATE BRANCH feature [FROM main]` | Create a branch |
| `SELECT name, target FROM red.branches` | List the branches |
| `DROP BRANCH feature` | Remove a branch |
| `CREATE TAG 'v1.0'` | Mark the current commit |
| `SELECT name, target FROM red.tags` | List the tags |
| `DROP TAG 'v1.0'` | Remove a tag |
| `CHECKOUT feature` | Switch to a branch, a tag or a commit |
| `SELECT head_ref, head_commit FROM red.status` | Show the current branch and commit |
| `MERGE feature` | Merge a branch into the current one |
| `CHERRY PICK '<hash>'` | Apply one commit to the current branch |
| `REVERT '<hash>'` | Undo one commit with a new commit |
| `RESET [SOFT \| MIXED \| HARD] TO main` | Move the current branch. The default is `MIXED`; `HARD` also restores the data |

Put names with characters such as `-` or `.` in quotes: `CREATE BRANCH 'feature-x'`.

> [!WARNING]
> `CHECKOUT` over HTTP or gRPC changes the branch for all HTTP and gRPC clients.
> Run branch commands on the primary. A replica refuses them, except `CHECKOUT`.
>
> Other users of the server can read checkpoint messages, branch names and tag names.
> Don't write secrets into them.

### Example: change data on a branch and merge it

```sql
CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, age INTEGER);
ALTER TABLE users SET VERSIONED = true;
INSERT INTO users (id, name, age) VALUES (1, 'Alice', 33);
CHECKPOINT 'seed users' AUTHOR 'Alice <alice@example.com>';

CREATE BRANCH feature FROM main;
CHECKOUT feature;
UPDATE users SET age = 34 WHERE id = 1;
CHECKPOINT 'correct the age of alice';

CHECKOUT main;
SELECT age FROM users AS OF BRANCH 'feature' WHERE id = 1;
MERGE feature;
SELECT age FROM users WHERE id = 1;
```

Commit your changes on both branches before you merge. If both branches changed
the same field to different values, `MERGE` answers `conflicts=1`, changes no
data, and the branch takes no further commits until the conflict is resolved. So
[compare the branches first](../guides/git-for-data.md#5-compare-the-two-branches).

`MERGE` can be refused with `finish active transactions before moving branch history`
although no transaction is open. Run `CHECKPOINT '…'` right before the `MERGE`. If the
`CHECKPOINT` is refused with the same text, run it again.

**Don't use events to keep a copy of a table if you work on branches.** A change on a
branch sends its event right away, not when the branch is merged, and `MERGE` sends no
events for the changes it brings in. So the copy can miss merged changes and contain
changes that were never merged.

A failed statement answers with status 400, or 404 if the branch, tag or commit
doesn't exist:

```json
{ "ok": false, "error": "not found: tag `refs/tags/v9` does not exist" }
```

---

## SQL: `AS OF` time-travel clause

Extends the `FROM` clause of any SELECT. Goes after the table
name and alias, before `WHERE`:

```sql
SELECT * FROM users AS OF COMMIT '7a1ab1bb...' WHERE age > 21;

SELECT name FROM users AS OF BRANCH 'staging' LIMIT 5;

SELECT * FROM orders AS OF TAG 'v1.0' WHERE total > 100;

SELECT * FROM events AS OF TIMESTAMP 1710000000000;

SELECT * FROM t AS OF SNAPSHOT 42;
```

`AS OF` works only in a `SELECT` that reads one table directly. In a subquery, a `WITH`
query, a `UNION`, a view or `INSERT ... SELECT` it is an error: see
[Known Issues](../reference/limitations.md#known-issues).

Grammar:

```
<table_query>  ::= SELECT ... FROM <table> [<alias>] [<as_of>]
                   [WHERE ...] [GROUP BY ...] [ORDER BY ...]
                   [LIMIT ...] [OFFSET ...] [WITH EXPAND ...]

<as_of>        ::= AS OF <spec>
<spec>         ::= COMMIT    <string-literal>
                 | BRANCH    <string-literal>
                 | TAG       <string-literal>
                 | TIMESTAMP <integer>    ; unix epoch ms
                 | SNAPSHOT  <integer>    ; raw MVCC xid
```

### Behaviour

- **Opt-in gate** (Phase 7): `AS OF` on a user collection that
  has not opted into VCS via `vcs.set_versioned(name, true)`
  raises an error (`AS OF requires a versioned collection`).
  Internal `red_*` collections are append-only and always accept
  `AS OF` without opt-in.
- The clause is resolved to an MVCC `xid` before execution and a
  `CurrentSnapshotGuard` is installed for the scope of the
  statement. Nested subqueries that don't declare their own
  `AS OF` inherit the installed snapshot — they see the same
  historical state. A nested `AS OF` that names another version is an
  error.
- Unknown commits / branches / tags raise `NotFound`.
- Malformed `AS OF` (e.g. `AS OF COMMIT 42` instead of a string
  literal) raises a parse error.
- `AS OF SNAPSHOT <xid>` never fails the resolver — the raw xid
  is used directly. Use this only when you already know the xid
  (diagnostics, advanced tooling).
- Writes inside a statement with `AS OF` are **not** prevented;
  if you UPDATE a row while viewing a past snapshot, the write
  stamps the current xid and is visible to every future
  snapshot. Mixing time-travel and mutation is intentionally
  left to the caller — use sessions or explicit transactions to
  separate them.

### Interaction with MVCC

`AS OF` reuses the regular visibility check
`Snapshot::sees(xmin, xmax)`. Rows with `xmin == 0` (pre-MVCC
bootstrap data) are visible at every past snapshot. Rows whose
`xmin` is aborted (rolled-back transaction) stay invisible
regardless of `AS OF` — the abort set is consulted in the same
way as live queries.

---

## Error taxonomy

All VCS entry points surface errors through `RedDBError`:

| Variant | When |
|---------|------|
| `NotFound` | unknown commit / branch / tag / ref |
| `InvalidConfig` | malformed input (empty commitish, root commit as cherry-pick target, duplicate branch, etc.) |
| `ReadOnly` | attempt to delete a protected branch |
| `Internal` | storage failure (propagated from the unified store) |

Hard reset restores the selected commit's data view. Clean cherry-pick and
revert apply native entity changes. Divergent merge applies nonconflicting
changes and preserves native value types. A conflicting merge leaves live
data unchanged until every conflict has a persisted `ours`, `theirs`,
`base`, or `delete` choice and the pending merge is committed. Checkpoint
and reopen preserve pending merges and choices.

Data application covers the canonical 8-model taxonomy and its profiles (ADR 0087):
Table (`standard` / `ledger`), Document, Graph (`standard` / `tree`), Vector,
KV (`standard` / `config` / `vault`), TimeSeries (`standard` / `metrics`),
Queue, and Stream (`CollectionModel::Mixed` is retired, and standalone
probabilistic structures live in `red.sketches` rather than user collections).
Queue merges version payload changes; delivery state stays local to a writer
epoch. Merge does not copy leases or replay acknowledgements.
See the [model validation matrix](./model-validation.md).

Versioned metrics use retained raw samples for reads instead of shared rollups,
and raw retention cannot reclaim pinned history.

Vault merge retains sealed payloads, while diff and conflict output expose only
metadata. VCS data changes recheck collection privileges, RLS and keyed
Config/Vault capabilities, including fast-forward and hard reset. Changing
the history setting requires active transactions to finish first.

Merge, cherry-pick, revert and hard reset validate the resulting collection
against its current contract. Table checks, required columns, generated
columns, unique constraints/indexes and vector dimensions are enforced.
Generated columns are recomputed from merged inputs. Append-only contracts
reject data merges that replace existing payloads; native Queue/TimeSeries/
Metrics retirement remains valid. Moving HEAD selects a historical view without
erasing immutable versions. Contracts are shared catalog
metadata, not branch history. DROP and physical TRUNCATE reject versioned
collections; use versioned deletes or QUEUE PURGE to retain history.
