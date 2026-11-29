---
"@reddb-io/cli": patch
---

A checkpoint that meets an open transaction writes a delta instead of copying the table, and the transaction's rows stay findable by index after it commits.

- On a disk-resident table with indexes, any checkpoint taken while a transaction had uncommitted changes on the table copied the whole table, and so did every following checkpoint until the transaction ended. The checkpoint now defers those rows, writes the rest as a delta, and revisits the deferred rows at the next checkpoint, with index entries computed from the same image the data tree publishes.
- Fixes a read bug: the index entries of rows written by a transaction that was open while a checkpoint ran were dropped from memory at the end of that checkpoint, so after the commit an index lookup did not find those rows until a later checkpoint copied the table (on 1.43.10: 0 of 50 rows found by index, 50 by a walk). Both the B-tree and hash indexes now keep the entries of the rows a checkpoint deferred.
- Fixes index entries missing for good: when a table's very first checkpoint met an open transaction on it, the following checkpoints updated its data in place while keeping the indexes built before, and the table's first disk base was installed with indexes that lacked the transaction's rows (a lookup by key or index did not find them, a walk did). Such a table is now copied with its indexes until its rows are published.
