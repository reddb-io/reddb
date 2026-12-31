---
"@reddb-io/sdk": minor
"@reddb-io/cli": patch
---

Add atomic `runManySync(rows)` for prepared writes in the native Node driver. Reduce work for unique-key reads and short ordered pages, and lower initial memory use for automatically sized embedded databases on Linux.
