---
"@reddb-io/cli": patch
---

A server that starts with an empty data folder takes the newest state from its remote store (B-816). Before, it took the newest online backup, even if the file from the last checkpoint or stop had newer rows. Those rows were missing without an error. If the two come from different databases, the server now stops with an error.
