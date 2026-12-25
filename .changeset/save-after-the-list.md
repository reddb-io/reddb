---
"@reddb-io/cli": patch
---

A table is saved again after many of its rows changed at once, and writers no longer wait for it. The server keeps a list of up to 16,384 changed rows for each table between two checkpoints. When more had changed, for example through one large `INSERT` or while a small table grew past 32,768 rows, no checkpoint by volume was due for that table any more: its write-ahead log grew until memory ran short, and the next start had to read all of it. The next checkpoint then copied the whole table while every writer waited, for 30 seconds with 7,900,000 rows. (B-1071, B-1101)

- Such a table is copied in the background when the log has reached 500 MB, or a quarter of the memory limit on smaller servers. A short table is saved once for a long log, not after every ten thousand changed rows. After a crash the server may therefore have up to 500 MB of log to read at its start.
- The copy keeps its own list of the rows that change meanwhile, so that a single statement with more rows than the usual list no longer makes it start over. Its pages are written, and brought to the disk, while writers go on. When they are faster than the copy, each statement waits for at most 100 ms, and one with many rows for 50 microseconds for each of them, at most 2 seconds.
- A checkpoint counts the rows of all its tables together: it copies tables with more than 16,384 rows in all before it stops the writers. It looks once more right before that, and copies a table that a large statement has changed in between.
- `CHECKPOINT` and a planned stop wait for a copy that is already running instead of making a second one.
- A statement or `COMMIT` that finds the memory for rows used up no longer copies whole tables itself while every writer waits. It leaves that to the copy in the background, and new statements wait until it has made room.
- The memory of rows that were written out is freed after the writers go on.
- When writers of several tables ask for a checkpoint and one of them is done, the others are not repeated for the same rows.
