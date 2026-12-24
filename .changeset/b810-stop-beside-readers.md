---
"@reddb-io/cli": patch
---

A planned stop no longer copies a whole table because a statement still reads it (B-810). Such a stop could take minutes. Now it waits a few seconds for the reader, then leaves the table's last changes in the log. The next start applies them. A server that sends its data file to a remote backend still copies the table, because that file must be complete. Once the final save has begun, the server also refuses new writes instead of accepting them until it exits.
