---
"@reddb-io/cli": patch
---

With `RED_LEASE_REQUIRED=true`, a restart keeps confirmed rows that were not published yet. If another server has taken over in the meantime, the server uses the published copy and moves its own files to a folder next to the data. Its old changes no longer overwrite the rows of the new server.

**Before you upgrade, stop the server normally:** stop your applications first, then the server with `docker stop`, `systemctl stop` or `SIGTERM`, and wait until its process has ended. Then no row is missing. The protection begins with the first start of this version. Rows that v1.62.24 confirmed but hadn't published before a crash can still be missing after the upgrade.
