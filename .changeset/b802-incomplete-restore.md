---
"@reddb-io/cli": patch
---

A restore stops with an error if the newest backup or the end of the replication log is missing (B-802). Before, it restored older data and reported success. `red pitr-restore --allow-incomplete`, `"allow_incomplete": true` in `POST /admin/restore` and `RED_RESTORE_INCOMPLETE=true` at the start of a server restore what is left, with a warning. Backups without a description of the newest one can still be restored, also with a warning.
