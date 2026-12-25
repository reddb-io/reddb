---
"@reddb-io/cli": patch
---

Fixed a log that grew without end. After one `INSERT` of more rows than the list of changed rows holds, and on servers with small tables only, no write asked for a checkpoint any more, and the next start had to replay the whole log. `reddb_checkpoint_whole_copies_total` now counts the copies of large tables by reason.
