---
"@reddb-io/cli": patch
---

A multi-row INSERT into a table that gained a column through ALTER TABLE ADD COLUMN keeps that column's values; they were stored as NULL. A GROUP BY puts rows that lack a grouped column (such as rows written before the column was added) in the NULL group instead of leaving them out.
