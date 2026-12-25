---
"@reddb-io/cli": patch
---

A server that stops during `TREE INSERT`, `TREE MOVE`, `TREE DELETE`, `TREE REBALANCE`, `CREATE TREE` or `DROP TREE` no longer leaves a part of the command, on replicas too. Clients that change the same tree at the same time wait for each other. Two clients that create the same tree at the same time no longer both get it. In a tree that a crash has broken before, `TREE MOVE` puts a node without a parent back, `TREE DELETE` removes it, and the other commands work again. (B-996)
