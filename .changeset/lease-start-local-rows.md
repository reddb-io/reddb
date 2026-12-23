---
"@reddb-io/cli": patch
---

With `RED_LEASE_REQUIRED=true`, a restart keeps confirmed rows that were not published yet. If another server has taken over in the meantime, the server uses the published copy and moves its own files to a folder next to the data. Its old changes no longer overwrite the rows of the new server.
