---
"@reddb-io/cli": patch
---

ASK and embedded table and scan queries now find rows saved to disk, including after a restart. They include new rows and leave out rows that have since been deleted or replaced.
