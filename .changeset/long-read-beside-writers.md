---
"@reddb-io/cli": patch
---

A long read no longer stops writers while the server saves. Before, a save that came due beside a long `SELECT` or an open cursor held every write until that read ended. When large `SELECT`s of one table overlap without a gap for a long time, new ones now wait up to 10 seconds, so that the server can save that table and the log stays small.
