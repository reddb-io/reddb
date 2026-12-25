---
"@reddb-io/cli": patch
---

A search by an index that starts at the same moment as a save no longer reads the index while the save changes it. In rare cases the search could miss a row, or the index answered with errors until the next restart.
