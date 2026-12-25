---
"@reddb-io/cli": patch
---

Starts and checkpoints that compare a whole table with its saved rows need less CPU. The checksum of a saved page was calculated again for every row on it; now it is calculated once for the page.
