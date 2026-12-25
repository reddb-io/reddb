---
"@reddb-io/cli": patch
---

One read that the disk does not answer now fails only its statement. Before, every later read of that table or index failed until a restart. A checkpoint asks the disk again, for up to 0.4 seconds. Before, the server saved nothing more until a restart.
