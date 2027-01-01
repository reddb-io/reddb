---
"@reddb-io/cli": minor
---

Wire Block 3 cluster features end-to-end across `LiveClusterCoordinator`, gRPC, HTTP routes, `StatelessRouterNode`, and Prometheus metrics: per-range Multi-Raft runtime engine and `GrpcMultiRaftService`, cluster-wide HLC-ordered changefeeds with resolved-timestamp watermarks, online range merges with protocol version v4 capability gates, and multi-node E2E verification.
