---
"@reddb-io/sdk": patch
"@reddb-io/cli": patch
---

Modularize `reddb-io-server` feature boundaries so embedded consumers (`drivers/node`, `reddb-io-ffi`, and `reddb-io-client` with `embedded`) compile without `cluster`, `reddb-io-topology`, `ec`, `edge_sync`, `backup_bootstrap`, server-only `presentation`/`replication` modules, `ai`, or outbound TLS/HTTP stacks (`ureq`, `rustls`, `ring`, `http`, `prost`, `snap`, `flate2`, `tracing-subscriber`, heavy `tokio` features).
