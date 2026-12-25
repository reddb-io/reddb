---
"@reddb-io/cli": patch
---

A long filter over documents, a time range over a hypertable and a search for its newest rows no longer hold up `UPDATE`, `DELETE` and `INSERT` statements on the same table while the server saves it (B-1114).
