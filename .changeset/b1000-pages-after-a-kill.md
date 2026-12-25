---
"@reddb-io/cli": patch
---

A server that was killed while it saved column blocks lost the pages of these blocks: the file kept them for good and grew with every such kill, and the commands that recover a damaged file (`red salvage-paged-indexes`, `red salvage-paged-collections`, `red recover-paged-wal`) refused it. The next start now finds these pages and uses them again. These commands also accept files with pages that older versions lost, leave them out and say how many there were (B-1000, B-1021).
