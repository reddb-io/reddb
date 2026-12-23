---
"@reddb-io/cli": patch
---

The cleanup of old row versions keeps up with steady updates of a large table (B-516). In a table with more than 32,768 rows, it removed at most 2,048 versions per checkpoint, so the file grew and every scan got slower. It now follows the number of rows that statements change, and its own work counts towards the next checkpoint. After a burst of updates, the server takes the checkpoints that the cleanup waits for by itself.
