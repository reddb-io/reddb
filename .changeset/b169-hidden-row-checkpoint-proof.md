---
"@reddb-io/cli": patch
---

Avoid copying an entire collection during an incremental checkpoint when only inserts from open or rolled-back transactions lack retained WAL records. Committed rows still require a WAL record.
