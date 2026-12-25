# CLI Reference

The `red` CLI is the unified binary for running and interacting with RedDB.

## Usage

```bash
red <command> [args] [flags]
```

## Commands

| Command | Description |
|:--------|:------------|
| `server` | Start the database server (router, HTTP, gRPC, or wire) |
| `query` | One-shot SQL with `--path` (embedded) and `--param` bindings |
| `insert` | Insert one row from a JSON object |
| `get` | Show one item by its `rid` |
| `delete` | Delete command (does not delete anything yet) |
| `health` | Run a health check against a server |
| `doctor` | Probe `/metrics` + `/admin/status` against operator-tunable thresholds |
| `replica` | Start as a read replica connected to a primary |
| `status` | Status command (does not contact a server yet) |
| `tick` | Run maintenance/reclaim tick operations |
| `service` | Install or inspect a systemd service |
| `mcp` | Start MCP server for AI agent integration |
| `bootstrap` | Create the first administrator in a new vault before starting the server |
| `admin` | Operator catalog and cache commands |
| `connect` | Connect to a remote RedDB server (interactive REPL) |
| `version` | Show version information |

## Global Flags

| Flag | Short | Description |
|:-----|:------|:------------|
| `--help` | `-h` | Show help |
| `--json` | `-j` | Force JSON output |
| `--output FORMAT` | `-o` | Output format: `text`, `json`, `yaml` |
| `--verbose` | `-v` | Verbose output |
| `--no-color` | | Accepted for compatibility; currently a no-op (command output is not colored) |
| `--version` | | Show version |

## red server

Start the database server.

By default, `red server` without explicit transport flags starts the routed front-door on `127.0.0.1:5050`, which accepts HTTP, gRPC, and wire traffic on one address.

```bash
red server [--grpc] [--http] [--grpc-bind 127.0.0.1:55055] [--http-bind 127.0.0.1:5000] [--wire-bind 127.0.0.1:5050] [--path ./data/reddb.rdb]
```

| Flag | Short | Default | Description |
|:-----|:------|:--------|:------------|
| `--path` | `-d` | `./data/reddb.rdb` | Database file path (omit for in-memory) |
| `--bind` | `-b` | router `127.0.0.1:5050` | Routed front-door by default; also works as the legacy single-transport bind address when a transport is selected |
| `--grpc` | | | Enable gRPC API |
| `--http` | | | Enable HTTP API |
| `--grpc-bind` | | | Explicit gRPC bind address |
| `--http-bind` | | | Explicit HTTP bind address |
| `--wire-bind` | | | Explicit wire TCP bind address |
| `--wire-tls-bind` | | | Explicit wire TLS bind address |
| `--wire-tls-cert` | | | TLS certificate PEM for wire TLS |
| `--wire-tls-key` | | | TLS private key PEM for wire TLS |
| `--http-tls-bind` | | | HTTPS address, next to `--http-bind` |
| `--http-tls-cert` | | | Certificate file (PEM) for HTTPS |
| `--http-tls-key` | | | Private key file (PEM) for HTTPS |
| `--pg-bind` | | | Address for PostgreSQL clients, such as `psql` |
| `--role` | `-r` | `standalone` | Replication role: `standalone`, `primary`, `replica` |
| `--primary-addr` | | | Primary gRPC address (for replica mode) |
| `--read-only` | | | Open in read-only mode |
| `--no-create-if-missing` | | | Refuse to start unless `--path` already holds a store; also `REDDB_NO_CREATE_IF_MISSING=true`. See [Requiring existing data](#requiring-existing-data) |
| `--auth` | | `false` | Enable authentication |
| `--require-auth` | | `false` | Reject anonymous requests; implies `--auth` |
| `--vault` | | `false` | Enable encrypted auth/secret vault |
| `--no-auth` | | `false` | Hard-disable auth and vault for local/dev boots |
| `--bootstrap-preset` | | `simple` | First-boot preset: `simple`, `production`, `regulated`, `cloud` |
| `--bootstrap-manifest` | | | First-boot manifest JSON path; can supply preset/admin intent with `password_file` secrets. Set the certificate file with `REDDB_BOOTSTRAP_CERT_OUT` |
| `--bootstrap-admin` | | | First admin username for production/cloud bootstrap |
| `--bootstrap-admin-password-file` | | | File containing first admin password |
| `--cloud-head-admin` | | | Cloud preset head/platform admin username |
| `--cloud-head-admin-password-file` | | | File containing cloud head admin password |
| `--customer-admin` | | | Cloud preset customer admin username |
| `--customer-admin-password-file` | | | File containing cloud customer admin password |

Examples:

```bash
# Default routed front-door for gRPC, HTTP and wire
red server --path ./data/reddb.rdb

# Local dev with both APIs
red server --path ./data/reddb.rdb --grpc-bind 127.0.0.1:55055 --http-bind 127.0.0.1:5000

# Wire-only server
red server --path ./data/reddb.rdb --wire-bind 127.0.0.1:5050

# HTTP-only server
red server --http --bind 0.0.0.0:5000

# Primary mode with a login, for a database that already has users
red server --path ./data/primary.rdb --role primary --vault --require-auth --grpc-bind 0.0.0.0:55055 --http-bind 0.0.0.0:5000

# First boot from mounted files, with no secrets on argv
REDDB_BOOTSTRAP_CERT_OUT=/run/reddb/bootstrap/certificate \
red server --path /data/reddb.rdb --vault --require-auth \
  --bootstrap-manifest /etc/reddb/bootstrap.json
```

### Requiring existing data

`--no-create-if-missing` (or `REDDB_NO_CREATE_IF_MISSING=true`) makes the server refuse to start instead of creating a new, empty database. It holds on every path, including `--vault`, `--bootstrap-preset` and the first-boot self-bootstrap: with the flag set, no store, vault, certificate or support directory is initialised.

There is no separate "create" flag. A platform that provisions databases passes nothing on the first boot (the default creates the store and runs the bootstrap preset) and passes the flag on every later start:

```bash
# First provisioning: creates the store, the vault and the certificate
red server --path /data/data.rdb --vault true --bootstrap-preset cloud ...

# Every later start: the store must already be there
red server --path /data/data.rdb --vault true --bootstrap-preset cloud ... --no-create-if-missing
```

`--path` holds a store when it is a non-empty regular file whose head carries a RedDB store signature (native paged file, embedded single-file artifact, or legacy binary dump). Only the data file counts, never the files beside it. Refused: a missing file, a directory, an empty file, and a file with no store signature. A directory holding only leftovers (a lock file, an empty WAL, a support directory, a lone `cert.pem`) has no data file, so it is refused too.

Hydration runs before the check: a staged replica rebootstrap, a replica snapshot from the primary, or a remote restore (`RED_BACKEND` with auto-restore) may still bring the store in. If nothing does, the server stops.

A refused start exits with status `66` and writes one line to stderr that begins with the stable code `RED_DATA_MISSING`:

```text
red server: RED_DATA_MISSING: refusing to create a new database at /data/data.rdb: the data file does not exist and --no-create-if-missing (REDDB_NO_CREATE_IF_MISSING) requires existing data
```

The reason after the path is one of: `the data file does not exist`, `the data path is a directory, not a database file`, `the data path is not a regular file`, `the data file is empty`, `the data file holds no RedDB store signature`. A refused start leaves no new files behind.

## red service

Install or inspect a systemd unit.

```bash
red service <install|print-unit> [--binary /usr/local/bin/red] [--grpc-bind 127.0.0.1:55055] [--http-bind 127.0.0.1:5000] [--path /var/lib/reddb/data.rdb] [--vault --require-auth --certificate-file /etc/reddb/certificate]
```

| Flag | Short | Default | Description |
|:-----|:------|:--------|:------------|
| `--binary` | | `/usr/local/bin/red` | Path to the `red` binary |
| `--service-name` | | `reddb` | systemd unit name |
| `--user` | | `reddb` | Service user |
| `--group` | | `reddb` | Service group |
| `--path` | `-d` | `/var/lib/reddb/data.rdb` | Persistent database file path |
| `--bind` | `-b` | router `127.0.0.1:5050` | Routed front-door by default; also works as the legacy single-transport bind address when a transport is selected |
| `--grpc` | | | Enable gRPC API in the service |
| `--http` | | | Enable HTTP API in the service |
| `--grpc-bind` | | | Explicit gRPC bind address |
| `--http-bind` | | | Explicit HTTP bind address |
| `--vault` | | | Keep users in the encrypted vault |
| `--require-auth` | | | Require a login |
| `--certificate-file` | | | Full path of the file with the vault certificate. The unit contains only the path |

To require a login, use `--vault`, `--require-auth` and `--certificate-file` together. The service
cannot read a certificate below `/home`, `/root`, `/run/user`, `/tmp` or `/var/tmp`.

On a new installation, if the certificate file is missing or empty, `install` writes the unit and
leaves the service stopped. Follow the printed steps to create the first administrator and save
the certificate before starting the service.

If the service is already running, `install` restarts it with the new options. This closes existing
connections. If the requested certificate file is missing or empty, the command leaves the running
process and its unit unchanged.

After starting the service, `install` checks that the same process is still running five seconds
later. If the check fails, run the `journalctl` command shown in the error. The new unit remains
in place. Run `install` again with the previous options to restore them.

Examples:

```bash
sudo red service install \
  --binary /usr/local/bin/red \
  --path /var/lib/reddb/data.rdb \
  --bind 127.0.0.1:5050

red service print-unit \
  --path /var/lib/reddb/data.rdb \
  --grpc-bind 127.0.0.1:55055 \
  --http-bind 127.0.0.1:5000
```

## red query

Run one SQL statement on a running server (`--bind`), on a local file (`--path`) or on an empty
database in memory.

```bash
red query "SELECT * FROM users WHERE age > 21" --path ./data.rdb
```

| Flag | Short | Default | Description |
|:-----|:------|:--------|:------------|
| `--path` | | (in-memory) | Open a local `.rdb` file |
| `--bind` | `-b` | | HTTP address of a running server |
| `--dry-run` | | `false` | Show the plan of the statement and change nothing |
| `--param` | `-p` | | Positional parameter for `$1`, `$2`, … (repeatable) |
| `--param-type` | | (auto) | Type override for the preceding `--param` |
| `--format` | | `table` | Row output format: `table`, `json`, `ndjson`, `csv`, `tsv`, `toon` |
| `--json` | | `false` | Emit a JSON envelope on stdout |

### Ephemeral file queries

`red query` can load one or more local CSV/TSV files into a throwaway
in-memory store before running the SQL. Every leading data-file
argument is loaded; the first non-file positional is the SQL.

```bash
red query users.csv orders.csv \
  "SELECT t1.name, t2.total FROM t1 JOIN t2 ON t1.id = t2.user_id"
```

Each file is addressable by its sanitized file-stem collection name and
by its positional alias. With one file, `t` remains the alias. With
multiple files, aliases are `t1`, `t2`, and so on in argument order.

Stem collisions are deterministic: the first file keeps the sanitized
stem, and later collisions receive `_2`, `_3`, and later suffixes in
argument order. For example, `items.csv` and `items!!.csv` load as
`items` and `items_2`; `t1` and `t2` remain the guaranteed-unambiguous
handles. The aliases and stem names are real collections in the
ephemeral store, so they work in queries and catalog commands such as
`SHOW STATS t1`.

#### Canonical funnel demo

This is the canonical copy-pasteable file-to-store funnel. The same
sequence is pinned by
`tests/grouped/cli_transport/e2e_issue_1786_ephemeral_query.rs`.

```bash
cat > users.csv <<'CSV'
id,name
1,Ada
2,Linus
CSV

cat > orders.json <<'JSON'
[
  {"id":100,"user_id":1,"total":42},
  {"id":101,"user_id":2,"total":7}
]
JSON

red query users.csv orders.json "SHOW STATS users" --json
red query users.csv orders.json "SHOW STATS orders" --json

red query users.csv orders.json \
  "SELECT users.name AS name, orders.total AS total \
   FROM users JOIN orders ON users.id = orders.user_id \
   WHERE orders.total > 20" \
  --format csv

red query users.csv orders.json \
  "SELECT users.name AS name, orders.total AS total \
   FROM users JOIN orders ON users.id = orders.user_id \
   WHERE orders.total > 20" \
  --format json \
  --save funnel.rdb

red query --path funnel.rdb \
  "SELECT users.name AS name, orders.total AS total \
   FROM users JOIN orders ON users.id = orders.user_id \
   WHERE orders.total > 20" \
  --format json

red query --path funnel.rdb "SHOW STATS orders" --json
```

### Parameterized queries

`--param <value>` (or `-p <value>`) binds positionally — the first
param fills `$1`, the second `$2`, and so on. Values are auto-typed:
anything that parses as JSON is taken as that JSON type, otherwise
the value is bound as text.

Put the SQL in **single quotes**. Inside double quotes, the shell replaces `$1` before `red`
sees it.

```bash
red query 'SELECT $1' -p 42
```

| Input | Bound as |
|:------|:---------|
| `42` | integer |
| `2.5` | float |
| `true` / `false` | boolean |
| `null` | NULL |
| `[1,2,3]` | vector |
| `hello` | text |

`@<path>` reads the file at `<path>` and uses its (JSON) content as
the parameter — useful for large vectors:

```bash
red query 'SEARCH SIMILAR $1 COLLECTION embeddings LIMIT 5' \
  --param @query_vec.json \
  --path ./data.rdb
```

`--param-type` overrides the auto-type for the **preceding**
`--param`. Accepted: `text`, `int`, `float`, `bool`, `null`, `vec`,
`json`.

```bash
# Force "42" to bind as a text literal (otherwise it would auto-type to int).
red query 'SELECT * FROM t WHERE name = $1' \
  --param 42 --param-type text \
  --path ./data.rdb

# Two-arg INSERT.
red query 'INSERT INTO articles (title, body) VALUES ($1, $2)' \
  --param 'AI Safety' --param @body.txt \
  --path ./data.rdb
```

Parameter binding goes through the same `user_params` binder the
HTTP `/query` and `POST { "query": ..., "params": [...] }` paths
use, so semantics are identical across surfaces.

### Agent output

Use `--format toon` when query rows are headed into an agent or LLM
context. TOON (Token-Oriented Object Notation) keeps a single column
header and emits comma-delimited row values, so repeated object keys are
not duplicated per row:

```bash
red query data.csv "SELECT id, name FROM t ORDER BY id" --format toon
```

```toon
[2]{id,name}:
  1,Ada
  2,Linus
```

For that representative two-row shape, the equivalent compact JSON is
48 bytes, while TOON is 32 bytes, a 33% reduction in the text that
tokenizers must consume. The exact token reduction depends on row width,
column names, and the target tokenizer; wider rowsets tend to benefit
more because the column names are not repeated for every row.

Examples:

```bash
red connect --query "SELECT * FROM users" 127.0.0.1:55055
curl -X POST http://127.0.0.1:5000/query -H 'content-type: application/json' -d '{"query":"FROM ANY LIMIT 10"}'
```

## red insert

Insert one row from a JSON object.

```bash
red insert <collection> '<json>' --path <file>
red insert <collection> '<json>' --bind <host:port>
```

> [!IMPORTANT]
> Always give `--path` or `--bind`. Without them, `red insert`, `red get` and `red delete` stop
> with an error. `red query` runs in an empty database in memory, which is gone when the
> command ends, and says so.

| Flag | Short | Description |
|:-----|:------|:------------|
| `--path` | `-p` | Local database file |
| `--bind` | `-b` | HTTP address of a running server |

Examples:

```bash
red insert users '{"name":"Alice","age":30}' --path ./data.rdb
red insert users '{"name":"Alice","age":30}' --bind 127.0.0.1:5000
```

## red get

Show one item by its `rid`. The flags are the same as for `red insert`.

```bash
red get users 1029 --path ./data.rdb
```

## red delete

Delete one item by its `rid`. The flags are the same as for `red insert`. If the collection has
no item with this `rid`, the command fails.

```bash
red delete users 1029 --path ./data.rdb
```

## red status

Show how long a server runs and how much it holds. With `--path`, open a local file instead.
A server with a login needs `--token` or `RED_ADMIN_TOKEN`.

```bash
red status --bind 127.0.0.1:5000
red status --path ./data.rdb
```

## red health

Use the first two commands to check whether the process answers. Use the third to
decide when to send queries.

```bash
red health --http --bind 127.0.0.1:5000
red health --grpc --bind 127.0.0.1:55055
red health ready --http --bind 127.0.0.1:5000
```

The command exits `0` on success and `1` on failure. The two-second limit covers
name lookup, connection, handshake and reply together.

| Command | What counts as success |
|:--------|:-----------------------|
| `red health --http` | HTTP 200 from `GET /health/live` |
| `red health --grpc` | A successful `Health` RPC or the temporary liveness reply during recovery |
| `red health ready --http` | HTTP 200 from `GET /health/ready` |

The gRPC check asks only whether the listener answers. RedDB replies `alive`
without collecting database diagnostics.
The `ready` command uses HTTP, even when you supply `--grpc`.

The dedicated plain HTTP and gRPC ports can answer liveness checks while the
database is still opening. Readiness can time out then. To check startup separately, use
[`GET /health/startup`](../reference/health.md#during-recovery).

Use `--bind` (`-b`) to change the address. The commands above show the defaults
for HTTP and gRPC. Without a transport flag, `red health` uses `127.0.0.1:5050`.
RedWire and PostgreSQL can reject its HTTP request by closing the connection.
That can count as a sign of life. Use an explicit transport to check the reply.

## red doctor

Probe the running server's `/metrics` and `/admin/status` against
operator-tunable thresholds. Use it in scripts and runbooks, but not as a check that restarts
the server: a missing backup is also a warning. For that, use `/health/live`.

```bash
red doctor --bind <host>:<port> [--token <admin-token>] [--json] \
  [--backup-age-warn-secs 600] [--backup-age-crit-secs 3600] \
  [--wal-lag-warn 1000] [--wal-lag-crit 10000]
```

| Flag | Default | Description |
|:-----|:--------|:------------|
| `--bind` | `127.0.0.1:5000` | Server address (HTTP). |
| `--token` | `$RED_ADMIN_TOKEN` | Admin token, or the login token of an administrator. Without it, a server with an administrator answers 401, and the result is critical. |
| `--json` | off | Emit a structured report instead of human-readable text. |
| `--backup-age-warn-secs` | `600` | Warn when `reddb_backup_age_seconds` exceeds this. |
| `--backup-age-crit-secs` | `3600` | Critical when `reddb_backup_age_seconds` exceeds this. |
| `--wal-lag-warn` | `1000` | Warn on `reddb_wal_archive_lag_records`. |
| `--wal-lag-crit` | `10000` | Critical on `reddb_wal_archive_lag_records`. |

Exit codes are stable for automation:

| Code | Meaning |
|------|---------|
| `0` | Healthy. No checks fired. |
| `1` | At least one warning, for example an old backup, no online backup yet, or a read-only server such as a replica. |
| `2` | At least one critical (lease lost, divergence, server unreachable, sha256 mismatch). |

Examples:

```bash
# Quick local probe
red doctor --bind 127.0.0.1:5000

# Show only the checks that need attention
red doctor --bind 127.0.0.1:5000 --json | jq '.data.checks[] | select(.severity != "ok")'

# Tighter backup SLA
red doctor --bind 127.0.0.1:5000 \
  --backup-age-warn-secs 120 --backup-age-crit-secs 600
```

## red tick

Run maintenance operations on a running server.

```bash
red tick [--bind 127.0.0.1:5000] [--operations maintenance,retention,checkpoint] [--dry-run]
```

| Flag | Short | Default | Description |
|:-----|:------|:--------|:------------|
| `--bind` | `-b` | `127.0.0.1:5000` | HTTP server address |
| `--operations` | | `maintenance,retention,checkpoint` | Comma-separated operations. Use `checkpoint` while no updates are running |
| `--dry-run` | | `false` | Validate operation plan without applying |

## red replica

Start as a read replica.

```bash
red replica --primary-addr http://primary:55055 [--grpc-bind 127.0.0.1:55055] [--http-bind 127.0.0.1:5000] [--wire-bind 127.0.0.1:5050] [--path ./data/replica.rdb]
```

| Flag | Short | Default | Description |
|:-----|:------|:--------|:------------|
| `--primary-addr` | `-p` | | Primary gRPC address |
| `--path` | `-d` | `./data/reddb.rdb` | Local replica path |
| `--bind` | `-b` | gRPC `127.0.0.1:55055` | Legacy single-transport bind address |
| `--grpc` | | | Enable gRPC |
| `--http` | | | Enable HTTP |
| `--grpc-bind` | | | Explicit gRPC bind address |
| `--http-bind` | | | Explicit HTTP bind address |
| `--wire-bind` | | | Explicit wire TCP bind address |
| `--auth` | | `false` | Enable authentication |
| `--require-auth` | | `false` | Reject anonymous requests; implies `--auth` |
| `--vault` | | `false` | Enable encrypted auth/secret vault |
| `--no-auth` | | `false` | Hard-disable auth and vault for local/dev boots |

## red mcp

Start the MCP server for AI agent integration.

```bash
red mcp [--uri memory://]
```

| Flag | Short | Default | Description |
|:-----|:------|:--------|:------------|
| `--uri` | | `REDDB_MCP_URI` or `memory://` | Connection URI; `memory://` and `file://` run embedded, remote schemes are selected by URI scheme |
| `--path` | `-d` | (in-memory) | Legacy file-backed embedded path when `--uri`/`REDDB_MCP_URI` is not set |
| `--allow-write` | | `false` | Allow tools and statements that change data. Without it, a session can only read |
| `--allow-admin` | | `false` | Allow the vault and account tools too |

See [MCP](./mcp.md) for the tools and for remote servers.

## red acp

Start the local ACP v1/v2 session adapter backed by the native ASK harness.
An ACP-compatible host launches this command as a child process and exchanges
JSON-RPC messages over stdio. It is not an interactive terminal: running it by
hand leaves it waiting for protocol input rather than displaying a prompt.

```bash
red acp [--path ./data/reddb.rdb]
```

| Flag | Short | Default | Description |
|:-----|:------|:--------|:------------|
| `--path` | `-d` | (in-memory) | Path to a single-file embedded database |

The adapter uses newline-delimited JSON-RPC over stdio and negotiates v1 or v2
during `initialize`. ACP v2 remains draft. The adapter is embedded-only in this
release; it does not advertise remote authentication or external MCP
attachment. For remote databases, use authenticated MCP and its `reddb.ask`
tool. See [ACP (ASK sessions)](/api/acp.md) for the ASK/MCP/ACP decision guide,
provider setup, host configuration, and protocol lifecycle.

## red bootstrap

Create the first administrator offline. Start in a private directory with a
`data` subdirectory, a new database path and a protected `admin-password.txt`
containing one line. The vault certificate goes to standard output. Use a
new, owner-only destination for it and keep a separate secure copy.
Never redirect another bootstrap into an existing certificate file.

```bash
red bootstrap --path ./data/reddb.rdb --vault --username admin \
  --password-stdin < admin-password.txt > vault.cert
```

Start the server with the same database file and certificate. This example
uses a loopback listener and requires authentication.

```bash
REDDB_CERTIFICATE_FILE=./vault.cert red server --http --bind 127.0.0.1:5000 \
  --path ./data/reddb.rdb --vault --require-auth
```

[Log in as admin](../security/tokens.md#login) and check the identity
before creating other users. See [vault startup](../security/vault.md)
for certificate storage and unsealing.

## red auth

Manage the users of a running server over HTTP. The answer is the JSON of the server. A refusal
ends with exit code 1.

```bash
red auth login --user admin --password <password> --bind 127.0.0.1:5000
red auth create-user --user alice --password <password> --role write --token <token>
red auth list-users --token <token>
```

| Flag | Short | Description |
|:-----|:------|:------------|
| `--bind` | `-b` | HTTP address of the server. Defaults to `127.0.0.1:5000` |
| `--token` | `-t` | Login token of an administrator (env: `RED_ADMIN_TOKEN`) |
| `--user` | `-u` | Username |
| `--password` | `-p` | Password. Other users of the machine can see it while the command runs |
| `--role` | `-r` | `read`, `write` or `admin`. Defaults to `read` |

`red auth bootstrap --password <password>` creates the first administrator of a server that
accepts it over HTTP. For a new database, prefer [red bootstrap](#red-bootstrap). See also
[account management](../security/rbac.md) and [HTTP authentication](../security/tokens.md).

## red admin

Run operator commands against the HTTP server. Catalog commands are SQL wrappers
over the read-only `red.*` collections; see [`docs/cli/red-admin.md`](../cli/red-admin.md).

```bash
red admin collections list [--type table] [--include-internal] [--json|--csv]
red admin collections show <name>
red admin collections stats [<name>]
red admin indices list [--collection <name>]
red admin policies list [--collection <name>]
red admin query "SELECT * FROM red.collections LIMIT 20"
```

## red connect

Interactive REPL to a remote server.

```bash
red connect [--token <token>] [--query <sql>] <addr>
```

| Flag | Description |
|:-----|:------------|
| `--token` | Authentication token |
| `--query` | Execute a single query (non-interactive) |

Examples:

```bash
# Interactive REPL
red connect 127.0.0.1:55055

# One-shot query
red connect --query "SELECT * FROM users" 127.0.0.1:55055
```

## Examples

```bash
# Start server, insert data, and query
red server --path ./data/reddb.rdb --grpc-bind 127.0.0.1:55055 --http-bind 127.0.0.1:5000 &
curl -X POST http://127.0.0.1:5000/collections/users/rows -H 'content-type: application/json' -d '{"fields":{"name":"Alice","age":30}}'
red connect --query "SELECT * FROM users" 127.0.0.1:55055
red health --http --bind 127.0.0.1:5000
red tick --bind 127.0.0.1:5000 --operations maintenance,retention
```
