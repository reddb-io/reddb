---
"@reddb-io/cli": patch
---

`INSERT INTO <graph> EDGE` finds a node by its label again after a checkpoint and after a restart. Before, it was refused with "no graph node with label", and only the number of the node (`rid`) worked. After a restart, the first edge that uses a label reads the nodes of the graph once (B-206).

An edge no longer accepts the label of a node that was rolled back or that another transaction has not committed yet. Before, inserting such a node again made its label "ambiguous" (B-732).
