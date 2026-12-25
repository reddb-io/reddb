---
"@reddb-io/cli": patch
---

A table is saved again after many of its rows changed at once. The server keeps a list of up to 16,384 changed rows for each table between two checkpoints. When more had changed, for example through one large `INSERT` or while a small table grew past 32,768 rows, no checkpoint by volume was due for that table any more: its write-ahead log grew until memory ran short, and the next start had to read all of it. Such a table is now copied in the background when the log has reached 128 MB, or 500 MB if only few of its rows changed, and less on servers with little memory. The copy also keeps up with writers that change more rows meanwhile than the list holds, so they do not wait for it. (B-1071) Tables with at most 32,768 rows are not covered yet: a long log alone still does not make the server save them.
