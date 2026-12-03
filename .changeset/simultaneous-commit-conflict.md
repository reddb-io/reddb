---
"@reddb-io/cli": patch
---

Prevent concurrent writers from acknowledging divergent versions of a table row. Explicit commits validate through publication, and an autocommit UPDATE or DELETE reports a serialization conflict if another writer already owns the row version.

Keep superseded row versions hidden from fresh readers while a stale transaction stages an UPDATE or DELETE.
