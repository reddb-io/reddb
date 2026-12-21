---
"@reddb-io/cli": patch
---

Initialize brand-new empty embedded single-file and in-memory databases at `STORE_VERSION_CURRENT` and persist the empty snapshot under the embedded writer lock before accepting writes so extra timeseries fields succeed immediately before the first checkpoint and survive abrupt reopen without blindly promoting existing snapshotless WAL containers.
