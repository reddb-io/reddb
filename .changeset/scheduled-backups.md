---
"@reddb-io/cli": patch
---

`RED_BACKUP_INTERVAL_SECS` now works. Before, no code read it, although several of our examples set it: **servers started from those examples made no regular backups.** It needs `RED_BACKUP_RETENTION_COUNT` too, the number of scheduled backups to keep, because each one is a full copy. The log says at the start which schedule is active, or what is missing. A wrong value never stops the start.

- `backup.retention_count` works. Only backups that the schedule made are removed, and only after the new one could be read back. Backups made by hand or by earlier versions are never removed. If you never changed the setting, all backups are kept.
- `SET CONFIG backup.enabled`, `backup.interval_secs` and `backup.retention_count` take effect at once, and the answer says so if all copies stay. A value that can't work is refused. Before, an interval from `SET CONFIG` had no effect. If you set one shorter than an hour that way, it begins to count only when you also set `backup.retention_count`, or set the interval again. Until then the log says so.
- The next backup is due one interval after the newest one in the store. Before, each restart began the wait again, so a server that restarted every night never made a daily backup.
- The log says why a scheduled backup failed.
