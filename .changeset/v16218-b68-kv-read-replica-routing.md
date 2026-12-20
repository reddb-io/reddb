---
"@reddb-io/cli": patch
---

Allow strict exact-grammar read-only `KV GET` and `KV LIST` statements to route to eligible read replicas when callers opt into explicit replica read consistency (`Eventual`, `BoundedStaleness`, or `Causal`), while failing closed to the primary on all writes, `WATCH`, `VAULT`, `CONFIG`, `red.*` namespaces, comments, placeholders, multi-statement inputs, and any non-matching or trailing tokens (`B-68`).
