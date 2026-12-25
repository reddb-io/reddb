---
"@reddb-io/cli": patch
"@reddb-io/sdk": patch
---

`INSERT INTO <graph> EDGE` finds nodes by their label again after the restart of a primary. It was refused with "no graph node with label" for every node written before the restart.
