---
"@reddb-io/cli": patch
---

Re-dial replica gRPC channels with fresh DNS resolution and bounded TCP/HTTP2 keepalives on primary disconnects (`B-49`), propagate refreshed channels to `observe_volumes`, and reconcile `pending_ack_lsn` immediately upon reconnect so synchronous `1P+NR` replication recovers automatically across Kubernetes StatefulSet Pod IP rotations without restarting replicas.
