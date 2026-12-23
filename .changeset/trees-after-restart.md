---
"@reddb-io/cli": patch
---

Trees work after a restart again. With the default or the `embedded` storage preset, `TREE VALIDATE` and all other tree commands said after a restart that the root node was missing, and `DROP TREE` left the nodes in the graph. No nodes were lost, and trees made with earlier versions work again without any repair.
