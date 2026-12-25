---
"@reddb-io/cli": patch
---

A long read no longer stops writers while the server saves. Before, a save that came due beside a long `SELECT` or an open cursor held every write until that read ended.
