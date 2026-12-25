---
"@reddb-io/cli": patch
---

A server that was killed while it saved column blocks lost the pages of these blocks: the file kept them for good and grew with every such kill, and `red compact` refused the file. The next start now finds these pages and uses them again. `red compact` also accepts files with pages that older versions lost, leaves them out and says how many there were (B-1000, B-1021).
