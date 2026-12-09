---
"@reddb-io/cli": patch
---

Keep a writable server's transient files and audit log on its data volume instead of the system temp dir. In the default embedded single-file profile the server wrote its audit log to `/tmp/reddb-embedded-runtime/audit-<pid>/`, where it grew without bound and got pods with a small `/tmp` emptyDir evicted. The server now writes the audit log to `<data>.red/logs/audit.log` and keeps aggregate spill batches, backup and lease staging and control-record downloads in `<data>.red/tmp` (or `REDDB_TEMP_DIR`), which it locks and empties at startup so a crash cannot leak files. Audit rotation now keeps only the newest `RED_AUDIT_MAX_ARCHIVES` compressed archives (default 16, `0` keeps all), bounding the log at about `RED_AUDIT_MAX_BYTES` plus those archives.
