---
"@reddb-io/cli": patch
---

A statement that changes more rows than a checkpoint writes as a delta no longer leaves a large table to be copied whole. On a table of more than 65,536 rows, or one much larger than the statement, checkpoints by write volume are taken between the statement's chunks: an UPDATE of 12,800 rows of a 160,000-row table takes 7.9 s instead of 4.2 s, and the checkpoint after it takes 0.2 s instead of holding every writer for 5.6 s while it copied the table. Smaller tables keep the copy, which takes two or three seconds, and a statement on them is not slowed down.
