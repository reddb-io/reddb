# Git for Data — End-to-End Tutorial

This guide takes one table through commits, a branch, a merge, and a look at an
older state. Everything is SQL, so it works the same over HTTP, in
`red connect` and in the drivers.

Start a server with an empty database:

```bash
red server --http --http-bind 127.0.0.1:5000 --path ./git-for-data.rdb
```

Send each statement with `POST /query`:

```bash
curl -s http://127.0.0.1:5000/query \
  -d '{"query": "SELECT name, target FROM red.branches"}'
```

> [!WARNING]
> `CHECKOUT` over HTTP or gRPC changes the branch for all HTTP and gRPC clients
> of the server. Use a server of your own for this guide.
>
> Other users of the server can read checkpoint messages, branch names and tag names.
> Don't write secrets into them.

---

## 1. Turn on versions for the table

Tables keep no history by default. Turn it on before you write the data:

```sql
CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, role TEXT, age INTEGER);
ALTER TABLE users SET VERSIONED = true;
```

Check which collections have versions turned on:

```sql
SELECT collection, versioned FROM red.versioned;
```

Without this step, the queries with `AS OF` in this guide give an error.

## 2. Make the first commit

```sql
INSERT INTO users (id, name, role, age) VALUES (1, 'Alice', 'viewer', 33), (2, 'Bob', 'viewer', 41);
CHECKPOINT 'seed users' AUTHOR 'Alice <alice@example.com>';
```

`CHECKPOINT` with a message makes a commit and answers with its hash. The first
commit also creates the branch `main`.

## 3. Work on a branch

```sql
CREATE BRANCH promote_admins FROM main;
CHECKOUT promote_admins;
UPDATE users SET role = 'admin' WHERE id = 1;
CHECKPOINT 'promote alice to admin';
```

## 4. Change something else on `main`

```sql
CHECKOUT main;
SELECT id, role, age FROM users ORDER BY id;
```

Alice is still a `viewer` here. The change is only on the branch.

```sql
UPDATE users SET age = 42 WHERE id = 2;
CHECKPOINT 'correct the age of bob';
```

## 5. Compare the two branches

Read the same rows from both branches:

```sql
SELECT id, role, age FROM users AS OF BRANCH 'main' ORDER BY id;
SELECT id, role, age FROM users AS OF BRANCH 'promote_admins' ORDER BY id;
```

The CLI prints only the rows that differ. It opens the file itself, so stop the
server first:

```bash
red vcs impact main promote_admins \
  "SELECT id, role, age FROM users ORDER BY id" --path ./git-for-data.rdb
```

## 6. Merge the branch

```sql
MERGE promote_admins;
SELECT id, role, age FROM users ORDER BY id;
```

`MERGE` answers `merge complete; conflicts=0`. The two branches changed different
rows, so both changes are now on `main`: Alice is an `admin`, and Bob is 42.

You don't need the branch any more:

```sql
DROP BRANCH promote_admins;
```

## 7. Both branches changed the same field

This is a conflict:

```sql
CREATE BRANCH editors FROM main;
CHECKOUT editors;
UPDATE users SET role = 'editor' WHERE id = 1;
CHECKPOINT 'alice becomes editor';

CHECKOUT main;
UPDATE users SET role = 'owner' WHERE id = 1;
CHECKPOINT 'alice becomes owner';
```

**Compare the branches before you merge,** as in step 5. If you merge now,
`MERGE` answers `conflicts=1`, changes no data, and the branch takes no further
commits until the conflict is resolved.

Decide on one value first, and write it on both branches:

```sql
CHECKOUT editors;
UPDATE users SET role = 'owner' WHERE id = 1;
CHECKPOINT 'agree on owner';

CHECKOUT main;
MERGE editors;
```

Now `MERGE` answers `conflicts=0`.

## 8. Mark a release and read it later

```sql
CREATE TAG 'v1.0';
UPDATE users SET role = 'viewer' WHERE id = 1;
CHECKPOINT 'alice is a viewer again';

SELECT role FROM users WHERE id = 1;
SELECT role FROM users AS OF TAG 'v1.0' WHERE id = 1;
```

The first query returns `viewer`, the second one `owner`.

## 9. Undo a commit

Find the hash of the commit, then revert it:

```sql
SELECT hash, message FROM red.commits ORDER BY height DESC LIMIT 1;
REVERT '<hash>';
SELECT role FROM users WHERE id = 1;
```

Alice is an `owner` again. `REVERT` makes a new commit and keeps the old one in
the history.

> [!WARNING]
> `REVERT` undoes everything in that commit, for every table with versions, also
> rows that other users wrote before the `CHECKPOINT`.

## Next steps

- [Command reference](/vcs/commands.md): all SQL statements and CLI commands
- [Architecture](/vcs/architecture.md): how commits and branches are stored
- [Known issues](../reference/limitations.md#known-issues): what branches don't
  do yet, for example on replicas
