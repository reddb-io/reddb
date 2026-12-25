---
"@reddb-io/cli": patch
---

Fix full reads that missed a row while another session changed it, or returned rows twice while the collection closed a memory segment. A long full read no longer holds up other writers of the collection when a segment is closed.
