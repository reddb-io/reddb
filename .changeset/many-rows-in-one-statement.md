---
"@reddb-io/cli": patch
---

Large `INSERT` batches now work with parameters, expressions, vectors, `RETURNING` and signed-in users. The parser applies its 8,192-token budget to one `VALUES` row or `IN` item at a time. It also limits the full statement to 1 MiB, 65,536 parsed cells across `VALUES` rows and 32,768 extra tokens across `IN` lists.
