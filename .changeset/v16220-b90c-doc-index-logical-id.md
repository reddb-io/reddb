---
"@reddb-io/cli": patch
---

Index document logical `id` consistently across HASH and BTREE indexes (resident, paged, checkpoint, reopen, and live DML) when a document JSON body omits `"id"`, while keeping explicit `"id"` values (including `"id": null`) authoritative.
