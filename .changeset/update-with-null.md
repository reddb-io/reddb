---
"@reddb-io/cli": patch
---

`UPDATE t SET a = a + 1` no longer fails as a whole when one row has `NULL` in `a`. That row gets `NULL`, as `SELECT a + 1` shows it. The same is true for `-`, `*`, `/`, `%` and functions, for a document without the field, and for `ON CONFLICT DO UPDATE`. `NULL || 'x'` is `NULL`, and `CAST(a AS TEXT)` for a row without a value is `NULL` instead of the text `NULL`, also in a `SELECT`. A column with `NOT NULL` still refuses it. `a += 1` is still refused for `NULL`; the message now says what to write instead.
