---
"@reddb-io/cli": patch
---

A server with replicas refuses new rows, updates and indexes at 85% of its memory limit, instead of being ended by the system without a message. Reads, `DELETE`, `TRUNCATE`, `DROP` and `VACUUM` still work; a `DELETE` of so many rows that it doesn't fit into the rest is refused with the number that fits, and new rows are accepted again when there is memory. The log also warns when the next start may need more memory than the limit allows. `VACUUM` on such a server needs much less memory of its own and is faster (B-880).
