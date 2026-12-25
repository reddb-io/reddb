---
"@reddb-io/cli": patch
---

Three places looked at the text of a statement instead of its meaning, so a second space, a line break or a comment between two words changed what they did. In a cluster, equal reads at the same moment share one answer: a read with a function that makes a new value, such as `UUIDV7()` or `gen_random_uuid ()`, now runs for each caller, so two callers no longer get the same id (B-1054). An answer as NDJSON keeps the order of the statement also with `ORDER  BY` (B-1052). In a cluster, `DROP  INDEX` no longer makes the servers forget the table for one that joins later, and `DROP` with a line break before `TABLE` does (B-1053).
