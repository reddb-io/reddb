---
"@reddb-io/cli": patch
---

Migrations no longer run twice. From v1.61.0 to v1.62.23, the migration commands didn't find migrations that a checkpoint had moved to disk: applied ones were reported as missing, and a migration with the same name could be created and applied again. In all earlier versions, a crash shortly after `APPLY MIGRATION` could also make an applied migration pending again. If the server stops while a migration is still running, check what it changed before you apply it again.
