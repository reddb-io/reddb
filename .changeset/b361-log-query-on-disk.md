---
"@reddb-io/cli": patch
---

`GET /logs/<name>/query` finds log entries on disk again. From v1.61.0 to v1.62.23 it only returned entries written since the last checkpoint or restart, without an error. `SELECT` on the same collection was right.
