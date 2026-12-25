---
"@reddb-io/cli": patch
---

A database that is a single file without pages no longer loses a definition when its log is full. A new table, a new column or a dropped table that arrived at that moment was missing in the file, and if the program was killed before the next change of a definition, it was gone after the next start. (B-1038)
