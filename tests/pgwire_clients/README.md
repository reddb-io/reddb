# PG-Wire real-client conformance harness

`run.sh` starts a local RedDB server with the PG listener enabled, proxies the
PG-Wire traffic for frame auditing, and runs three real PostgreSQL clients:

- `psycopg_client.py` in the pinned `PSYCOPG_IMAGE`
- `pgx_client.go` in the pinned `PGX_IMAGE`
- `JdbcClient.java` in the pinned `PGJDBC_IMAGE`

The script runs `assert_extended.py` against the proxy log, so a
green run proves that each client completed successfully and that the extended
protocol frames were observed. It then runs official libpq clients from
PostgreSQL 17, 18 and 19 through both TLS negotiation paths and checks SCRAM
with an incorrect password as well as a valid login.

Run it locally after building `red`:

```sh
cargo build --locked --bin red
bash tests/pgwire_clients/run.sh
```

## PGWire and RedWire parity

The server unit tests compare PostgreSQL text and binary parameters with
RedWire `QueryWithParams` at the shared executor boundary. They also start
both protocol sessions over in-memory streams on one database, write through
each session and read through the other. Run the focused checks without
Docker or external ports from the repository root.

The PR quick check exercises the JavaScript RedWire encoder with the text
and binary fields in `tests/fixtures/conformance/redwire/params/pgwire.json`.
The driver release workflow also runs the Rust tests below. They decode the
same fixtures with both server codecs. The PGWire client workflow runs the
PostgreSQL server tests and cross-protocol tests before the client matrix.

```sh
node --test tests/pgwire_clients/params.test.mjs
cargo test --locked -p reddb-io-server --lib -- pgwire_parity redwire_parity
```

The fixtures cover every SMALLINT, signed integer boundaries, unsigned OIDs,
floating-point precision, UTF-8, BYTEA, UUID, JSONB, timestamps and vectors.
The four-column Bind matrix covers all 256 combinations of input formats
and NULL positions. The read path checks all 16 result-format combinations
with text and binary keys, including exact field bytes. The session test
checks that a rolled-back PGWire insert stays invisible to RedWire, then
reuses the statement and key. The decoders must reject every truncated
prefix of the sample Bind and QueryWithParams payloads. Protocol errors are
followed by valid commands on the same sessions. Tests use fixed data and
compare decoded values to explicit expectations without timing thresholds.

To check the OID, REAL and byte-order fixtures independently in PostgreSQL
17, 18 or 19, the following should return a single row with all fields true.

```sql
SELECT '-1'::oid = '4294967295'::oid,
       encode(oidsend('4294967295'::oid), 'hex') = 'ffffffff',
       '0.1'::real::double precision = '0.10000000149011612'::double precision,
       encode(int4send(133), 'hex') = '00000085',
       encode(int4send(-133), 'hex') = 'ffffff7b',
       bool_and(int2send(i::int2) = decode(lpad(to_hex(i & 65535), 4, '0'), 'hex'))
FROM generate_series(-32768, 32767) AS s(i);
```

### Node.js binary results

Use the default text result format with `pg` 8.23.1. In a local comparison
with PostgreSQL 16.2 and RedDB, both sent `00000085` for binary INT4 133.
The optional binary result path in that driver returned 239 on both servers.
Text results, libpq binary results and the native RedWire JavaScript client
preserved all nine tested integer values. The JS fixture check exercises
parameter encoding independently of the third-party result parser.

## Local round-trip benchmark

Run against one or two **disposable** local RedDB PG listeners with TLS
disabled. Each connection uses the `reddb` database and user. The script
creates, seeds and drops `pg_latency_items` on each server.

```sh
python -m pip install "psycopg[binary]"
python tests/pgwire_clients/latency.py 15432 --out current.json
python tests/pgwire_clients/latency.py 15432 15433 --text-only --out pair.json
python tests/pgwire_clients/latency.py 15432 15433 --text-only --reverse --out reverse.json
```

The default run checks simple, extended, prepared text and prepared binary
results over warm libpq connections. Use `--text-only` for a baseline that
does not honor binary Bind requests. The script verifies values and formats
outside the timed loop, alternates servers, discards two warmup groups and
writes nanoseconds per operation for each group in port order. Compare the
medians on an idle machine. Timing is informational and has no pass threshold.

### Node.js binary results

Keep the default text results with the JavaScript driver `pg` 8.23.1.
In a prepared binary query, the driver returned 239 for the INTEGER 133.
The socket carried the correct four bytes (`00 00 00 85`), which libpq also
decoded as 133. The JavaScript driver converted the payload through UTF-8
before decoding it. Include integers above 127 and negative values when
rechecking this behavior with a different driver version.

## Array parameters and NetBird networks

The real-client checks cover prepared `= ANY(...)` queries with Go `pgx`,
Python psycopg, and Java pgJDBC. The pgx contract covers array OID inference,
empty and NULL arrays, NULL elements, and precise BIGINT matches.

Run the NetBird Management network lifecycle with Docker and Python's
`cryptography` package from a Linux checkout:

```sh
python3 tests/pgwire_clients/netbird_management.py --postgres-control
python3 tests/pgwire_clients/netbird_management.py --red target/debug/red
```

Both runs authenticate with local fixture credentials, list networks, create a
network, read it back by ID, and check that it appears in the list.

### NetBird workload and SQL inventory

```sh
python3 tests/pgwire_clients/netbird_parity.py --red target/debug/red --report /tmp/netbird-parity.json
```

The comparison runs the same authenticated workload on the pinned stock NetBird
Management image against clean PostgreSQL 17 and RedDB databases. It checks the
status and selected response values for each operation, including proxy cluster
listing, and repeats the workload after a Management restart. A stable JSON
report includes divergence details and the PostgreSQL protocol query templates
actually observed on both sides, including GORM migrations and background work.

The trace captures simple queries and the SQL submitted during Parse, without
Bind values. Its SQL inventory measures the exercised workload. Operations
that require a live device, proxy agent, or another deployment role need
additional fixtures. In GitHub Actions, use the `compare_netbird` input to run
the workload and attach its report.

## Compare the RedDB server against PostgreSQL

Run with Docker and Python 3.9 or later after building a Linux `red` binary.
The matrix uses disposable container databases and loopback connections.

```sh
python3 -B tests/pgwire_clients/client_matrix.py --red target/debug/red --json /tmp/pgwire-matrix.json
```

Each official `psql` version runs the same cases on RedDB and its matching
PostgreSQL release (17.12, 18.7, or 19.0). The cases cover simple queries, binds,
DDL and CRUD, types, errors, transactions and savepoints, upserts, constraints,
index creation, row locks, server-side SQL PREPARE, COPY, cursors, notifications,
and session settings. Each case gets a fresh client connection.

The same run compares extended-query message sequences and replies using the
[pgrust session test](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/tcop/postgres/src/session_tests.rs#L961)
as a reference. The comparison includes binary results, portal suspension and
name lifetimes. It excludes startup identity and source-location error fields.
Successful psql cases compare returned data. Expected SQL failures compare
SQLSTATE and output. The JSON report records both observations for each case.

The matrix continues after a difference and exits with status 1 if any case
differs or a PostgreSQL control fails. In GitHub Actions, enable the
`compare_postgres` workflow input to attach the JSON report. Use
`run.sh` for the additional psycopg, pgx, pgxpool/GORM, pgJDBC, TLS, SCRAM and
logical replication checks.

Additional forms remain outside this matrix. Current COPY support covers CSV
over simple-query STDIN/STDOUT with an input byte and cell limit. SQL cursors
are forward and scoped to an explicit transaction. Changes to application_name
and LISTEN/NOTIFY use autocommit.

## Measure the PostgreSQL SQL vocabulary

The `compare_vocabulary` workflow input compares the versioned corpus in
`vocabulary_cases.py` with PostgreSQL 17.12 and attaches the JSON report.
CI requires the original 65 forms and every added form whose parity has
been verified. The report includes both servers' observations and
distinguishes rejected SQL, different results, malformed server replies,
invalid PostgreSQL controls, and unexpected client failures.

Expanded coverage includes NetBird 0.84.1 Management SQL for group
membership, peer sessions, policy resources, and instance liveness. Driver
cases exercise bound catalog queries, array and JSONB operators, and
transactional DML with RETURNING.

The corpus samples application SQL using the PostgreSQL 17 command reference
and its functions and operators reference. The target is 99% of the measured
corpus. Keep stable identifiers, exercise each form against PostgreSQL before
adding it, and remove its identifier from `KNOWN_GAPS` when parity is verified.

To reproduce the report locally with Docker and a Linux `red` binary:

```sh
python3 -B tests/pgwire_clients/sql_vocabulary.py --red target/debug/red --postgres 17.12 --require-all --json /tmp/pgwire-vocabulary.json
```

Use `--require-baseline` to measure new forms marked as known gaps while
continuing to require parity for the rest of the corpus.

## Logical subscription contract

Run this separately as a non-root user with PostgreSQL server and client
binaries in `PATH`. It creates the publisher and subscriber in a temporary
directory. The RedDB invocation reports the first unsupported operation.

```sh
sh tests/pgwire_clients/logical_subscription.sh /absolute/path/to/red
```

The control starts a PostgreSQL publisher and matching subscriber in an isolated
network namespace. It checks initial table synchronization, transactional
changes, rollback, a primary-key update, deletion and catch-up after reconnect.

```sh
for version in 17.12 18.7 19.0; do
  docker run --rm -i --network none --user postgres --entrypoint sh \
    "postgres:$version-alpine" < tests/pgwire_clients/logical_subscription.sh || exit 1
done
```

## Adding a client

1. Add the client source file under `tests/pgwire_clients/`.
2. Add a digest-pinned image variable near the top of `run.sh`, following the
   existing `*_IMAGE` defaults. Use a multi-arch manifest digest when possible.
3. Add one `run_client "<name>" "$<IMAGE_VAR>" '<command>'` line. Keep the name
   stable because CI failure output uses it to identify the failing client.
4. Set a unique `application_name` in the client connection string.
5. Add the expected statements for that application name to `assert_extended.py`.
6. Run `bash tests/pgwire_clients/run.sh` and confirm the final frame audit passes.

## PostgreSQL SQL vocabulary

```sh
python3 tests/pgwire_clients/sql_vocabulary.py --red target/debug/red --postgres 17.12 --json vocabulary.json
```

The corpus in vocabulary_cases.py compares individual SQL forms against a
pinned PostgreSQL image. Each form counts once and matches when its
statements succeed and its result rows agree with PostgreSQL. Invalid
controls and unexpected transport failures are reported as test errors.
A rejected form, a malformed server reply, or a different result is a
compatibility gap. The percentage applies to the measured corpus. The
same form identifiers can be used to compare revisions and PostgreSQL
versions. Confirmed string-search forms also run in client_matrix.py as
regression gates.
