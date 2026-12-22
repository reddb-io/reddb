---
"@reddb-io/cli": patch
---

Collection, catalog, index, manifest and change listings return only the collections the caller may read. `GET /physical/*` and its gRPC equivalents now require a platform administrator, so monitoring accounts that read them need that role. Health and readiness probes keep their status codes and no longer name collections to other callers (B-164).
