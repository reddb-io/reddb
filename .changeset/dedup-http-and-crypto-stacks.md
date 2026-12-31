---
"@reddb-io/cli": patch
---

Remove duplicate `aws-lc-rs`/`jsonwebtoken` and `reqwest` dependency stacks from default `red` builds by verifying browser HS256 JWTs with RedDB's existing `hmac`/`sha2` primitives and backing `reddb-client`'s HTTP transport with `ureq` + `rustls`.
