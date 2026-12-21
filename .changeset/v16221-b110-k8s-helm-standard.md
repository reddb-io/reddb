---
"@reddb-io/cli": patch
---

Harden the official RedDB Helm chart (`charts/reddb`) and add curated copy-paste-ready Kubernetes deployment examples (`examples/kubernetes/{standalone,serverless,primary-replica,cluster}`) with strict client/internal network separation (`sessionAffinity: None` client Services exposing HTTP/RedWire/optional PGWire only, private headless gRPC/replication Services), mandatory `REDDB_SUPERVISOR_SHARED_SECRET` Kubernetes Secret wiring, default-on `NetworkPolicy` isolating internal gRPC strictly to cluster/replication pods, required 1-pod-per-node anti-affinity, `PodDisruptionBudget`, `/health/ready` probes, bounded `REDDB_MEMORY_BUDGET` support, Artifact Hub/OCI metadata, and expanded automated chart/manifest verification (`scripts/verify-helm-chart.sh`).
