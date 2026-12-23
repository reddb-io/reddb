---
"@reddb-io/cli": patch
---

`POST /admin/backup` and `POST /backup/trigger` fail when `RED_BACKEND` or `REDDB_BACKUP_S3_*` names a remote store that the server can't use. Until now they answered `ok: true` with `uploaded: false`, although no copy was made. Official builds don't include S3, so this happened with every `RED_BACKEND=s3` server. The server still starts, and its log now says why the store can't be used. Without a configured store the answer stays the same, with a message that no copy left the server.
