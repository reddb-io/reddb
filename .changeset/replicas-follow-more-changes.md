---
"@reddb-io/cli": patch
---

Replicas now follow more changes of the primary, such as `DROP`, `TRUNCATE` and `ALTER TABLE`. After the upgrade, copy every replica again into an empty data directory. The release notes show the order.
