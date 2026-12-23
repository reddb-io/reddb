# Git for Data — Overview

See [model validation](model-validation.md) for the current test inventory and
the remaining work across collection models.

> **Current limits:** On tables, `CHECKOUT` shows the data of the branch, and `MERGE`,
> `CHERRY PICK` and `REVERT` change the data. See the model validation page for the other
> models. A merge with conflicts changes no data, and the branch takes no further commits
> until they are resolved. Run branch commands only on the primary.
> Models with state outside the adopted MVCC entity history reject these
> operations conservatively, including when their entity diff appears empty.
> Graph entities inserted before versioning was enabled, or by older builds
> without an MVCC creation xid, can appear in earlier `AS OF` snapshots.
> Do not rely on these operations for reviewed publication of graph data.

RedDB persists commits, branches, tags and `HEAD` in regular collections.
Commits pin MVCC snapshots for the read and write paths that retain history.
The list below is not a claim of full Git semantics for all collections.

## What you get

| Operation | CLI | SQL |
|-----------|-----|-----|
| Commit | `red vcs commit` | `CHECKPOINT 'message'` |
| Log | `red vcs log` | `SELECT ... FROM red.commits` |
| Branch create | `red vcs branch` | `CREATE BRANCH x` |
| Branch list | `red vcs branches` | `SELECT ... FROM red.branches` |
| Branch delete | — | `DROP BRANCH x` |
| Tag create | `red vcs tag` | `CREATE TAG 'x'` |
| Tag list | `red vcs tags` | `SELECT ... FROM red.tags` |
| Tag delete | — | `DROP TAG 'x'` |
| Checkout | `red vcs checkout` | `CHECKOUT x` |
| Merge | `red vcs merge` | `MERGE x` |
| Cherry-pick | — | `CHERRY PICK '<hash>'` |
| Revert | — | `REVERT '<hash>'` |
| Reset | `red vcs reset` | `RESET [SOFT\|MIXED\|HARD] TO x` |
| Status | `red vcs status` | `SELECT ... FROM red.status` |
| Compare the result of a query | `red vcs impact` | — |
| Common ancestor | `red vcs lca` | — |
| Turn on versions | `red vcs versioned on X` | `ALTER TABLE ... SET VERSIONED = true` |
| List collections with versions | `red vcs versioned list` | `SELECT ... FROM red.versioned` |
| Resolve a name to a hash | `red vcs resolve` | — |
| Read an older state | — | `SELECT ... AS OF COMMIT\|BRANCH\|TAG\|TIMESTAMP\|SNAPSHOT ...` |

The CLI opens the database file itself, so stop the server first.

SQL time-travel (`SELECT ... AS OF COMMIT '<hash>'`) reads retained entity
versions through the commit's captured snapshot. Support depends on the
collection's write and read paths; see the model validation inventory.

## Why this design

RedDB uses MVCC snapshots and internal collections:

- **Snapshot retention** pins the earliest horizon needed by each commit,
  including transactions excluded while still active. Retaining older entity
  versions consumes storage; an xid is a transaction identifier, not a content hash.
- **Metadata collections** hold commits, refs, worksets and conflicts through
  the store's persistence paths. This alone does not make a sequence of metadata
  writes an atomic publication of user data.
- **`AS OF`** resolves a commit's xid and captured exclusions and installs the
  resulting snapshot for supported query paths.

## Use and implementation limits

Explicit commits can retain historical data for the adopted MVCC paths, and
diffs expose changes between those snapshots. Writes do not automatically create
VCS commits. Schema versioning remains implementation work. Historical data also does not guarantee
identical results from volatile functions or changing query definitions.

## Guarantees

- **Deterministic commit hash**: the hash includes `root_xid`, sorted parents,
  author, message and timestamp, with the `reddb-commit-v1` prefix. Identical
  values for all hash inputs yield the same hash.
- **Monotonic height**: each commit's `height = max(parents.height)
  + 1`, giving sub-linear LCA queries via height-ordered BFS.
- **Snapshot pins** are restored when the database reopens. Deleting a branch
  removes its reference; it does not delete the commit records or reclaim their
  retained history.
- **Hash scope** covers the listed commit metadata, not the entity bodies or
  every stored commit field. It is not a cryptographic integrity proof of the
  historical dataset.

## Opt-in per collection

**User collections are non-versioned by default.** Nothing you
create participates in Git-for-Data until you explicitly mark it:

```rust
// Library API
vcs.set_versioned("users", true)?;
vcs.set_versioned("sessions", false)?;  // default, shown for clarity
```

```bash
# CLI
red vcs versioned on users
red vcs versioned off users
red vcs versioned list
red vcs versioned check users
```

```sql
-- SQL DDL (works retroactively — see below)
ALTER TABLE users SET VERSIONED = true;
ALTER TABLE sessions SET VERSIONED = false;
```

```sql
-- Which collections have versions?
SELECT collection, versioned FROM red.versioned;
```

### Retroactive opt-in

`ALTER TABLE ... SET VERSIONED = true` can enable an existing collection.
Earlier commits are meaningful only to the extent that the collection already
retained MVCC versions with creation and deletion xids. Enabling the flag does
not reconstruct overwritten data or date an older unstamped insertion.

```sql
CREATE TABLE products (...);
INSERT INTO products VALUES (...);
-- no opt-in yet

-- make some commits at the VCS layer
-- ... (commits reference the products table even though it's
-- not explicitly opted in — their root_xid is still pinned)

ALTER TABLE products SET VERSIONED = true;

-- now this works:
SELECT * FROM products AS OF COMMIT '<older-hash>';
```

Opt in before writing data whose history must be retained. Versions already
overwritten or reclaimed cannot be recovered by changing the flag.

### What opt-in changes

- **`vcs_diff`** iterates only versioned collections.
- **`vcs_merge` / cherry-pick / revert** materialise conflicts
  only from versioned collections.
- **`AS OF` queries** error with
  `AS OF requires a versioned collection — \`X\` has not opted in`
  when the target table hasn't been flagged.
- **Internal `red_*` collections** are excluded from user opt-in and diffs.
  Their mutable metadata is not a historical copy of the catalog.
- **Storage**: adopted write paths preserve old physical versions. Commit
  pins constrain reclamation through the shared snapshot manager; they are
  not independent per-collection garbage-collection horizons.

### Default-off rationale

Most transactional data doesn't warrant history:

- Sessions, tokens, and short-TTL caches churn dozens of times
  per row per day — history would multiply their storage cost
  without any audit value.
- Queue consumption is operational. Versioning payloads is useful for agent
  branches, but delivery leases must stay local to each writer epoch.
- Vector indices and derived aggregates can be rebuilt from
  source data on demand.

Conversely, users / products / audit_log / transactional ledgers
are obvious opt-in candidates — every change should be reviewable
and reproducible.

## Storage footprint

VCS metadata lives in these `red_*` collections, created
on first boot:

| Collection | Contents |
|------------|----------|
| `red.vcs.commits` | commit rows — hash, root_xid, parents[], height, author, committer, message, timestamp_ms, signature |
| `red.vcs.refs` | branches (`refs/heads/*`), tags (`refs/tags/*`), per-connection `HEAD:<conn>` pointers |
| `red.vcs.worksets` | per-connection working/staged state — branch, base_commit, working_xid, merge_state_id |
| `red.vcs.closure` | commit ancestry index `(height, commit_hash, ancestor_hash)` for fast LCA |
| `red.vcs.conflicts` | unresolved merge conflicts — base/ours/theirs JSON + conflicting paths |
| `red.vcs.merge_state` | in-progress merge/cherry_pick/revert/rebase metadata |
| `red.vcs.remotes` | remote repository configuration (Phase 7) |
| `red.vcs.settings` | per-collection opt-in flag (`id = name`, `versioned = true`) |

Config defaults live in `red.config` under content keys `vcs.*` — inheriting
the same bare dot-notation pattern used by `ai.*`, `storage.*`, and friends.

## Next steps

- [Architecture](./architecture.md) — MVCC integration, hashing,
  commit lifecycle
- [Commands](./commands.md) — full reference for the CLI and SQL
- [Walkthrough](./walkthrough.md) — hands-on tutorial
- [Guides: Git for Data](../guides/git-for-data.md) — end-to-end
  scenario with real data
