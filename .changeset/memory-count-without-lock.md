---
"@reddb-io/cli": patch
---

Reads and writes no longer wait for one another to count the memory in use, so more connections make better use of more processor cores.
