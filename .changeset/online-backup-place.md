---
"@reddb-io/cli": patch
---

With `RED_BACKEND=fs` or `nfs` and an absolute path, online backups are now in the configured folder. Before, the snapshots and their list went to a folder of the same name below the one where the server was started, usually on the server's own disk, although the answer said `"uploaded": true`. The answer now also has `uploaded_to`, the full path of the snapshot.

**The server doesn't move backups that are already in the old place.** While they are there, it names both folders in its log at each start and in the answers of `POST /admin/backup` and `GET /recovery/restore-points`. To keep them, copy the files into the new folder. Relative paths keep their meaning, and nothing changes if you already set `REDDB_LOCAL_BACKEND_ROOT=/`.
