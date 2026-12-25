---
"@reddb-io/cli": patch
---

Views are still there after a restart. Until now the server forgot every view that is not a materialized one, and it had to be created again. Replicas get them too. A replica and a read-only server refuse `CREATE VIEW` and `DROP VIEW`.
