---
"@reddb-io/cli": patch
---

Prevent a managed cluster member returning with an empty disk from serving its former ranges before a surviving replica takes ownership. Queries can temporarily wait or fail during recovery.
