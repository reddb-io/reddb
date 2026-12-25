---
"@reddb-io/cli": patch
---

With `RED_LEASE_REQUIRED=true` and `RED_SERVERLESS_WAL_ARCHIVE=true`, a server that crashed starts again with all confirmed rows of its own disk. Before, every restart loaded the remote copy into a temporary folder and ignored the data folder, so the rows of the last seconds were missing. After a second crash, the newest rows were only in a folder `reddb-ephemeral-…` in the temporary folder of the system. Now the server uses its local files, unless another server has claimed the store since. In that case it moves them to a folder next to the data and loads the remote copy into the data folder. A line on standard error says which of the two was used and how old the remote copy is, and names the folders of earlier starts that can still hold newer rows. (B-604)
