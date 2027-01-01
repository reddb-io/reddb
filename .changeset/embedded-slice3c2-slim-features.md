---
"@reddb-io/sdk": patch
"@reddb-io/cli": patch
---

Add optional `url-parse` / `async-io` features on `reddb-io-wire` and optional `geo-h3` / `signed-writes` features on `reddb-io-server` (enabled by default under `server`), and gate server-only modules so embedded builds (`drivers/node`, `reddb-io-ffi`, `reddb-io-client --features embedded`) drop `geo`/`h3o`, `ed25519-dalek`, `url`/`idna`/`icu_*`, and `tokio/io-util`.
