---
"@reddb-io/cli": patch
---

A long read no longer stops the writers during a save that the server starts. Before, every write could wait until a long `SELECT` or an open cursor ended. A save that somebody asks for, with `POST /checkpoint` or for a backup, can still stop them. While a long read runs, the log is not cut.
