---
"@reddb-io/cli": patch
---

Tables that you update all the time stay small and fast (B-516): old row versions are removed as fast as steady updates create them. Before, in a table with more than 32,768 rows, the cleanup removed at most 2,048 versions per checkpoint, so the file grew and every scan got slower. After a burst of updates, the rest is removed when the server is less busy.
