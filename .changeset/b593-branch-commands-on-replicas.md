---
"@reddb-io/cli": patch
---

A replica refuses `CHECKPOINT`, `MERGE`, `RESET`, `REVERT`, `CHERRY PICK` and `RESOLVE CONFLICT`, as it already refused `CREATE BRANCH` and `CREATE TAG`. Run them on the primary. Before, a replica accepted them and changed its own copy: later rows from the primary could stay hidden there, also after the replica became the primary. `CHECKOUT` and `AS OF` still work on a replica. If one of these commands ran on a replica, build that replica again from an empty folder. (B-593)
