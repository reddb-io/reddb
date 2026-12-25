---
"@reddb-io/cli": patch
---

`COUNT(*)` and other aggregates of the rows near a point or in an area are faster. They read only the point of each row, and find rows of one page with one search. With an H3 index, this now also holds for tables and not only for documents.
