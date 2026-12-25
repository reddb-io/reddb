---
"@reddb-io/cli": patch
---

Fix `REVOKE` removing more than it names. `REVOKE INSERT` after `GRANT SELECT, INSERT` now leaves `SELECT`, and after `GRANT ALL` it leaves the other rights on the table. `REVOKE ALL` also removes single rights (B-290).
