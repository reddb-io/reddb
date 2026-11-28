---
"@reddb-io/cli": patch
---

B-tree searches no longer copy the keys they compare, a delete rebalances only when it has to, and an underfull leaf borrows until it is even with its sibling instead of one entry at a time. A checkpoint that applies a 2,048-row retention sweep holds writers about 30% less, and a load into a large table runs about 25% faster.

The first checkpoint after a crash writes the replayed rows instead of copying every large table that had more than 1,024 of them: recovery keeps the WAL reference of each row it replays.

A new table is first published by volume once it is large, instead of all at once at its first scheduled checkpoint (358,000 rows loaded in 19 s used to hold every writer for 13.6 s).
