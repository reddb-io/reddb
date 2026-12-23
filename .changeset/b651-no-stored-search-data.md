---
"@reddb-io/cli": patch
---

Creating and dropping collections and saving are faster on a database with many small vector or graph collections. The server no longer builds and stores prebuilt search data that no search read. The space it took is given back at the next save, and search indexes now show the state `ready` (B-651).
