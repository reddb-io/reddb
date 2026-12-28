---
"@reddb-io/cli": patch
---

A disk that gets full no longer stops all writes until a restart (B-1151). Before, the first write that didn't fit failed in the middle of a save, and the server refused every later write even when there was space again. Now `INSERT`, `UPDATE` and `CREATE` are refused with `507` before anything is written when less than 64 MB is left, or less than a tenth of a small disk. `DELETE`, `DROP` and `TRUNCATE` go on until half of that is left, so space can be made from inside. Reads always work. Rows that were deleted are room for new ones. Writes go on by themselves when there is a little more space than that again. `/health` stays at `200` with the state `degraded`, and `/ready` and `/ready/write` answer `503` in the meantime.

The server also takes a checkpoint before its log needs the space that is left. A checkpoint that has to write a whole table again is refused if that doesn't fit, and one in the background writes the other tables. On a primary the error also says how much space the log for the replicas holds. `RED_DISK_RESERVE_BYTES` changes the 64 MB; `0` turns the check off. If another program fills the disk to the last byte during a write, a restart is still needed.
