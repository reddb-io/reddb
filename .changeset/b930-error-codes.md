---
"@reddb-io/cli": patch
---

The PostgreSQL port answers a broken rule with the code of PostgreSQL: `23505` also for a unique index, `23502` for a missing value and `23514` for a `CHECK`. Until now these came back as `XX000`, an internal error.
