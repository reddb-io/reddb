---
"@reddb-io/cli": patch
---

`ROLLBACK` now undoes tree commands. Before, `TREE INSERT`, `TREE DELETE`, `TREE MOVE` or `TREE REBALANCE` followed by a `ROLLBACK` removed the links between existing nodes, `TREE DELETE` also lost the node, and a tree stayed gone after `DROP TREE`. Other connections see the changes of a transaction only after its `COMMIT`, and a crash before the `COMMIT` leaves the tree as it was.

`DELETE` of nodes and edges works in a transaction too. It was refused before.
