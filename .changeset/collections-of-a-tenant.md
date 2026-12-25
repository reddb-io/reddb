---
"@reddb-io/cli": patch
---

A user of a tenant drops, empties or alters only collections that are recorded for that tenant, and `HYPERTABLE_SWEEP_ALL_EXPIRED` sweeps only those. For any other collection, an administrator without a tenant can allow it with an access policy that names the collection.
