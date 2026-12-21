---
"@reddb-io/cli": patch
---

Add unified smart routing (`auto`, `direct`, `single-endpoint`) and strict per-connection `read-only` mode (`mode=read-only|read-write`, `routing=auto|direct|single-endpoint`, `maxLagMs`, `allowPrimaryFallback`) across Rust `reddb-client` and the Python PyO3 driver, eliminating silent primary fallback on read-only connections and unifying 16,384-slot BLAKE3 owner / `hot_mirror_replicas` routing and `0x31` `MOVED` handling into `connect(uri)`.
