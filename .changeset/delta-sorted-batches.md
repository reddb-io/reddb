---
"@reddb-io/cli": patch
---

A checkpoint writes a delta in about half the time. For every changed row it walked each tree from the root several times: to read the published image, to ask whether each index entry was there, and to insert each entry on its own. It now asks and writes each tree in key order, reaching a leaf once. A 200,000-row load into a table with a secondary index takes 50 s instead of 102 s, and the longest stretch with writers waiting is 1.0 s instead of 2.6 s.

A checkpoint by write volume is no longer taken while a scan holds the table. It could not write a delta then and copied every row instead, with the writers waiting on it and the scan waiting too: after a restart, a COUNT of 379,000 rows and the first checkpoint did that to each other for more than thirty seconds, and again after the next restart.
