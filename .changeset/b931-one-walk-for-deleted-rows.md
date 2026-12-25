---
"@reddb-io/cli": patch
---

A range read through an index no longer slows down with every deleted row after a restart (B-931). The restart gives stored versions of deleted rows an index entry again, and the read went through the whole table once for each of them. It now does so at most once for all of them, or a few times under a `LIMIT`.
