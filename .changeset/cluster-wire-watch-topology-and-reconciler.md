---
"@reddb-io/cli": minor
---

Wire `TopologyBroadcaster` and `GrpcTopologyService` end-to-end into `LiveClusterCoordinator` and `RedDBGrpcServer`, fix `StatelessRouterNode` streaming mirror-telemetry refresh and 1-hop `LIST` partition column routing, spawn the opt-in autonomous placement reconciler background loop with `GET /cluster/placement/reconciler`, and export parallel-commit, mirror-backpressure, and reconciler Prometheus metrics.
