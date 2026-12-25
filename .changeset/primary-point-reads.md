---
"@reddb-io/cli": patch
---

A primary answers reads by key over RedWire faster. Each of them went to another thread first, although such a read never waits for a replica.
