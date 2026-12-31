---
"@reddb-io/sdk": minor
"@reddb-io/cli": patch
---

Add `NativeStatement` with `better-sqlite3`-style `all`/`get`/`run`/`raw` sync & async methods, `db.transactionSync(fn)`, full TypeScript declarations (`querySync`, `executeSync`, `prepare`, `PreparedStatement`, `transactionSync`), zero-clone prepared execution (`Arc<PreparedStatement>` and `execute_prepared_direct`), fast prepared `UPDATE` / range-limit wiring, and selective `opt-level = 3` for hot Node addon decode crates.
