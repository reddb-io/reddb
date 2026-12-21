---
"@reddb-io/cli": patch
---

Add per-mirror readiness metadata (`hot_mirror_states` and `owner_applied_lsn`) to cluster topology, hot-mirror `MirrorOnly`/`MirrorBounded` local and scatter read routing with zero owner hops, and channel-authenticated (`REDDB_SUPERVISOR_SHARED_SECRET`/mTLS) verified client identity propagation for `ForwardQuery` preserving RLS, tenant isolation, and column masking (`B-118b`).
