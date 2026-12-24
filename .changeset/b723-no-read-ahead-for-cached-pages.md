---
"@reddb-io/cli": patch
---

Reading a whole table, collection or index range no longer waits for a read-ahead of pages that are already in memory (B-723). For each page, the server asked the system to load the next one, and waited for a helper thread to answer, also when that page was in its own page cache. It now asks only for pages that aren't there, and without the helper thread.
