---
"@reddb-io/cli": patch
---

Accept PostgreSQL `SELECT ALL`, `LIMIT ALL`, and null pagination counts. `LIMIT` and `FETCH ... ONLY` treat null as unbounded, while `OFFSET` treats null as zero, including when supplied as a bound parameter.
