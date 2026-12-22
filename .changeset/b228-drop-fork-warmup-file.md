---
"@reddb-io/cli": patch
---

`DROP FORK` now also deletes the fork's `.warmup` file. It used to stay on disk. The file is about 4 KB at most and holds page numbers, not data.
