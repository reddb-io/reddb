---
"@reddb-io/cli": patch
---

The first save after a large load waits for the disk far less often. It flushed the disk eight times for every column block it wrote into a free page (B-982).
