---
"@reddb-io/cli": patch
---

Prevent a managed cluster member returning with an empty disk from serving its former ranges before a surviving replica takes ownership. Queries can temporarily wait or fail during recovery.

Keep the supervisor's lease status and voting checks aligned with the primary's write gate during the final fraction of a millisecond before expiry.
