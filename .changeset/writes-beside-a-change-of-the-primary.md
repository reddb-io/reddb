---
"@reddb-io/cli": patch
---

During a change of the primary, a write is either on the new primary or refused. The former primary could still store a write and answer OK after it had handed over. A planned change now also stays with the old primary when the new one does not have every change in time.
