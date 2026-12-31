---
"@reddb-io/cli": minor
---

Add the isolated `RedDbDistTxn` gRPC service (`PrepareRange`, `CommitRange`, `AbortRange`, `QueryTxnStatus`, `HeartbeatTxn`), HLC-propagating peer RPC client, and durable 2PC participant intent and anchor-record engine with epoch fencing, Wait-Die conflict detection, and idempotent commit/abort semantics.
