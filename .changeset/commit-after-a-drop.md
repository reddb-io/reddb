---
"@reddb-io/cli": patch
---

A table that was dropped, emptied or made again while another client had changed it in an open transaction no longer gets the rows of that transaction back after a restart, or on a replica.
