---
"@reddb-io/cli": patch
---

A replica keeps running when a change from the primary removes nothing on it. Before, the replica process stopped, for example after `DROP QUEUE` on the primary, and stopped again at each start.
