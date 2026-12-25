---
"@reddb-io/cli": patch
---

An `UPDATE` that computes a value from itself (`SET n = n + 1`) works more than once on a node or an edge of a graph that keeps old versions. Before, every such `UPDATE` after the first change of the node was refused with "serialization conflict".
