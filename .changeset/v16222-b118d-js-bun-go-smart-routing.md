---
"@reddb-io/cli": patch
---

Add unified smart cluster routing (`auto`, `direct`, `single-endpoint`), strict per-connection `read-only` mode (with `allowPrimaryFallback=false` default, `Hello.read_only` + `FEATURE_READ_ONLY`, and `X-RedDB-Read-Only: true`), 16,384-slot BLAKE3 hash-slot parity, `hot_mirror_replicas` read preference, and non-transactional `0x31` `MovedRedirect` handling across the JS/TS, Bun, and Go drivers.
