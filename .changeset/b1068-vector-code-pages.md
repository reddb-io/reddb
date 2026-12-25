---
"@reddb-io/cli": patch
---

A vector collection no longer makes the database file larger with every start. Until now each `INSERT` also wrote the search code of the vector to pages of its own that nothing ever read, and the first `INSERT` after a start reserved at least 1 MB of new ones for each collection.
