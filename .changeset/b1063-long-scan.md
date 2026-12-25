---
"@reddb-io/cli": patch
---

A statement that reads a table for a long time no longer stops the writers of every table when a save comes. A save of the server leaves that table out, keeps its log and writes it later. `POST /checkpoint` waits for the statement beside the writers and answers when everything is written. If its time ends first, the answer is an error that names the tables.
