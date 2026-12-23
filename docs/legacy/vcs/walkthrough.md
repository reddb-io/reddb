# Git for Data — Walkthrough

Hands-on tour of the VCS layer with the `red` CLI. For the same steps in SQL, see the
[tutorial](../guides/git-for-data.md).

## Setup

```bash
cargo build --release --bin red
alias red=./target/release/red
```

**Add `--path /tmp/demo.rdb` to every command below.** Without it, each command
starts with an empty database and keeps nothing. The CLI opens the file itself,
so don't run a server on it at the same time.

## 0. Opt a user collection into VCS (required before AS OF)

User collections are non-versioned by default — VCS only touches
what you explicitly opt in. In SQL:

```sql
ALTER TABLE users SET VERSIONED = true;   -- SQL DDL
```

Or with the CLI:

```bash
red vcs versioned on users
```

Works *retroactively*: you can opt in after creating the table,
inserting rows, and even after making some commits — earlier
commits stay queryable via `AS OF COMMIT '<hash>'` as long as
they still hold their `xid` pin. See
[architecture → retroactive semantics](./architecture.md#retroactive-semantics).

Without opt-in, `SELECT ... AS OF` on that table returns an
explicit error:

```
AS OF requires a versioned collection — `users` has not opted in.
Call vcs.set_versioned("users", true) first.
```

## 1. First commit

```bash
$ red vcs commit "initial" --author alice --email alice@example.com
commit 7a1ab1bb5cbab92faedc9673b48d330d93fc6ea8dc42164cc9328ac942cd825d
Height 0
Message: initial
```

What happened under the hood:

- `snapshot_manager.begin()` + `commit()` allocated xid 1.
- SHA-256 of `("reddb-commit-v1" || 1 || "" || "alice" ||
  "alice@example.com" || "initial" || now_ms)` → commit hash.
- Row inserted into `red.vcs.commits`.
- `refs/heads/main` created, pointing at the new hash.
- `red.vcs.worksets` row for connection 1 updated.

## 2. Branch off and add more commits

```bash
$ red vcs branch feature-x
branch refs/heads/feature-x -> 7a1ab1bb...

$ red vcs checkout feature-x
switched to refs/heads/feature-x

$ red vcs commit "feat: step 1" --author alice --email alice@example.com
$ red vcs commit "feat: step 2" --author alice --email alice@example.com

$ red vcs log --branch feature-x --limit 5
commit <hash-3>
Author: alice <alice@example.com>
    feat: step 2

commit <hash-2>
Author: alice <alice@example.com>
    feat: step 1

commit 7a1ab1bb...
Author: alice <alice@example.com>
    initial
```

## 3. Parallel commit on main

```bash
$ red vcs checkout main
switched to refs/heads/main

$ red vcs commit "main: hotfix" --author alice --email alice@example.com

$ red vcs log --limit 2
commit <hotfix-hash>
Author: alice <alice@example.com>
    main: hotfix

commit 7a1ab1bb...
Author: alice <alice@example.com>
    initial
```

`main` and `feature-x` have now diverged.

## 4. Lowest common ancestor

```bash
$ red vcs lca main feature-x
7a1ab1bb5cbab92faedc9673b48d330d93fc6ea8dc42164cc9328ac942cd825d
```

The initial commit is the LCA — exactly what git would report.

## 5. Fast-forward merge (when possible)

```bash
$ red vcs checkout main
$ red vcs branch trivial --from main
$ red vcs checkout trivial
$ red vcs commit "trivial change"

$ red vcs checkout main
$ red vcs merge trivial
fast-forward
```

`main` now points at the `trivial` head — no merge commit because
`main` was an ancestor of `trivial`.

## 6. Non-fast-forward merge

With `main` and `feature-x` divergent:

```bash
$ red vcs checkout main
$ red vcs merge feature-x
merged (non-ff)
commit <merge-hash>
```

The new commit has two parents: `main`'s previous tip and the tip of `feature-x`.

If both branches changed the same field of a row to different values, the merge
finds a conflict. It then changes no data, and the branch takes no further commits
until the conflict is resolved. Compare the branches before you merge, see step 10.

## 7. Apply a single commit

The CLI has no command for this. Start the server and use SQL. This takes one
commit from another branch into `main`:

```sql
CHECKOUT main;
CHERRY PICK '<hash>';
```

The message of the new commit starts with `cherry-pick: `. The first commit of a
database can't be picked, and a merge commit can't either.

## 8. Undo a commit

This is SQL too:

```sql
REVERT '<hash>';
```

The new commit has the message `Revert "<original message>"`. It undoes everything
in that commit, for every table with versions.

## 9. Reset

```bash
$ red vcs reset <older-hash> --mode soft
```

`main` now points at `<older-hash>`, and the data stays as it is. With
`--mode hard`, the data goes back to that commit too.

## 10. Compare two branches

`red vcs impact` runs the same query on both and prints the rows that differ:

```bash
$ red vcs impact main feature-x "SELECT id, role FROM users ORDER BY id"
1 → 1 rows
- {"id":1,"role":"owner"}
+ {"id":1,"role":"editor"}
```

The first line of the output has the two commit hashes; it is left out here. In
SQL, read each branch with `AS OF BRANCH`, see the next step.

## 11. SQL time-travel

Once user collections have data, `AS OF` resolves any ref / hash
/ timestamp / snapshot to an MVCC xid and installs it for the
scope of the query:

```sql
-- state of users at a specific commit
SELECT * FROM users AS OF COMMIT '7a1ab1bb...' WHERE age > 21;

-- state on another branch (even after checkout to main)
SELECT name FROM users AS OF BRANCH 'staging' LIMIT 5;

-- state at a release tag
SELECT * FROM orders AS OF TAG 'v1.0' WHERE total > 100;

-- state at a point in wall-clock time
SELECT * FROM events AS OF TIMESTAMP 1710000000000;

-- state at a raw MVCC xid (power users)
SELECT * FROM users AS OF SNAPSHOT 42;
```

Everything the engine already does — filters, joins, aggregates,
vector search, graph traversals — runs unchanged. Only the
visibility check shifts.

## 12. Combined flow

A typical feature-branch flow in one script:

```bash
red vcs commit "baseline"
red vcs branch refactor
red vcs checkout refactor

# (mutate user data, create/update rows …)

red vcs commit "refactor: module A"
red vcs commit "refactor: module B"

# review what moved
red vcs log --branch refactor --limit 10
red vcs impact main refactor "SELECT id, name, role FROM users ORDER BY id"

# merge back
red vcs checkout main
red vcs merge refactor --no-ff -m "Release: refactor modules A+B"

# tag the merge
red vcs tag v1.0 main

# audit the state at release time six months later
# (works forever as long as the commit hash / tag exists)
# SELECT * FROM users AS OF TAG 'v1.0' WHERE ...
```

## 13. What's still manual

- **Remote push/pull** — Phase 7. Today the VCS is single-node;
  replication of commits/refs rides on the existing WAL + CDC
  pipeline, but there's no high-level `vcs push`/`vcs pull` yet.
- **`CHERRY PICK` and `REVERT`** work in SQL only, not in the CLI.

See the [architecture doc](./architecture.md) for how each piece
fits together, and the [command reference](./commands.md) for
the full surface.
