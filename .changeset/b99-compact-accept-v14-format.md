---
"@reddb-io/cli": patch
---

Accept native paged catalog format versions up to `STORE_VERSION_CURRENT` in offline `scrub_paged` and `compact_paged`, fixing false `unsupported native record format` rejections on fresh V14 databases while still rejecting unsupported legacy and future format versions.
