---
"@reddb-io/cli": patch
---

Extract pure, zero-IO cluster topology, membership, range ownership, failure-domain, partitioning, routing, and placement domain modules into the standalone `reddb-io-topology` workspace crate while preserving all `reddb_server::cluster::*` re-exports.
