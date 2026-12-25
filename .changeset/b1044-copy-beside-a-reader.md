---
"@reddb-io/cli": patch
---

A save no longer copies a whole table with all writers waiting because somebody reads that table at the moment the save begins (B-1044). With a million rows, a change waited three to five seconds. Clients that read without a pause no longer delay a save or keep a table from being saved. If a save still can't copy a table beside the writers, the log says why.
