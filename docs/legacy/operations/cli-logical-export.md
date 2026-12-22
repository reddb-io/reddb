# CLI logical JSON export

**`red dump` is a partial JSONL export.** For recovery or moving a database,
use a [physical backup or a snapshot and archived WAL](https://docs.reddb.io/guide/server/#backup).
A successful exit can accompany an empty file even when SQL returns rows.
Check counts and representative values against the source before using the export.

## Export and import rows

```sh
red dump --path source.rdb -o rows.jsonl
red restore --path scratch.rdb -i rows.jsonl
```

Row fields use RedDB's canonical JSON representation. Text is exported as its
actual contents, booleans and null remain JSON scalars, and exact large integers
and decimals use `$int`, `$uint` and `$decimal` envelopes. Restore uses the shared parameter decoder and a typed INSERT through the
runtime execution frame, preserving field names, quotes, backslashes and
Unicode without SQL-literal escaping. Earlier dumps containing SQL-formatted strings cannot be
unambiguously repaired: regenerate them from the original database.

## What the export leaves out

- Table definitions, indexes, tenancy and permissions are absent.
- Typed `SECRET` and `PASSWORD` values serialize as `***`. Import cannot recover
  those values. Ordinary text can still contain sensitive data.
- Graph node and edge records can have empty `fields` objects. Their properties
  and connections cannot be rebuilt from those objects.
- UUIDs can become text and timestamps can become integers. Numeric arrays bind
  as f32 vectors during import.

Virtual `red`, `red.*` and `__red_schema_*` collections are excluded because
they are rebuilt by the runtime and cannot be inserted into. The exporter also selects
`red.config` when `--collection` selects another collection. An unfiltered export
can include a separate encrypted vault-KV record. Its existing certificate
requirements still apply. Collection overrides do not rename `red.config`.

## Check the import

Restore continues past bad records, checkpoints successful imports, reports
line errors, and exits nonzero if any record failed. In `--json` mode a partial
restore emits the CLI error envelope on stderr. The import can leave partial results.
Use a fresh destination and check the exit status before using it.

Regression command (build `red` first):

```sh
REDDB_BINARY_PATH=/absolute/path/to/red python3 tests/cli_dump_restore.py
```
