---
"@reddb-io/cli": patch
---

Accept a database file name without a folder, such as `--path data.rdb`. Creating a database that way failed with "initialize RedDB metadata: io error", and an existing one opened but could not be checkpointed.
