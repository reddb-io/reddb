---
"@reddb-io/cli": patch
---

Enable `TCP_NODELAY` on accepted HTTP/HTTPS edge sockets in `axum_edge` to eliminate the 40 ms Linux Nagle/delayed-ACK tail latency floor, cache `FileControlPlaneLog` in memory with O(1) metadata/delta queries while preserving atomic fsync writes, and switch supervisor Raft heartbeats to wire-compatible per-peer O(1) delta/empty replication with automatic full-log resync and legacy-follower fallback.
