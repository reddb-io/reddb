---
"@reddb-io/cli": patch
---

Add bidirectional binary WAL replication streaming (`StreamWalBidi`) carrying inline binary replica ACKs on the same HTTP/2 stream (eliminating per-batch unary JSON `AckReplicaLsn` RPCs with automatic fallback for older primaries), configure 16 MiB / 4 MiB HTTP/2 windows on replica channels, and fix double-syncing in primary logical WAL projection flushes.
