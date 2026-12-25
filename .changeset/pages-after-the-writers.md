---
"@reddb-io/cli": patch
---

Writes wait much less while the server saves changed rows by itself: they go on before the pages are written to disk. With 8 GiB of memory the longest wait in our `UPDATE` test went from 1.9 to 0.8 seconds.
