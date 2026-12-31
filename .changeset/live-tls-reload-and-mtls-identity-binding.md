---
"@reddb-io/cli": minor
---

Add live SIGHUP TLS/mTLS certificate reload (`ReloadableCertResolver`, `ReloadableGrpcClientTls`, and global `TlsReloadRegistry`), outbound gRPC client mTLS configuration builder, and fail-closed X.509 cluster peer identity binding (`ClusterPeerIdentityPolicy` / `verify_peer_cert_matches_node_id`).
