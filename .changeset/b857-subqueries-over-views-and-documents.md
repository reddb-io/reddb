---
"@reddb-io/cli": patch
---

`EXISTS` and single-value subqueries now work over views and document collections, and for each document of a collection. They were refused before with "requires a declared inner table", "unknown column" or "not found". A name that both the document and the outer row can have is still refused: write its table first.
