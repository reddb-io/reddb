---
"@reddb-io/cli": patch
---

Fix two S3 backend defects that break the writer lease and serverless snapshot head on real object stores:

- Read object versions with `curl -I` instead of `-X HEAD`. With `-X HEAD`, curl waits for the `Content-Length` body that a HEAD response never sends. Every version read of a non-empty object then blocked until the server dropped the connection, which takes minutes on Cloudflare R2.
- Take the version installed by a conditional PUT from that PUT's own `ETag` response header instead of a follow-up HEAD. A writer that stalled between its PUT and the HEAD could adopt a successor's ETag and then overwrite the successor's lease or snapshot head with its next `If-Match`. A 2xx response without an `ETag` now fails closed.

Add the opt-in `s3_conditional_writes_live` provider qualification test (`REDDB_S3_CAS_FIXTURE`). It checks create-only and versioned PUTs, conditional DELETE, concurrent compare-and-swap races and lease fencing against a real staging bucket. Cloudflare R2 passes it. The OCI Object Storage S3 Compatibility API ignores `If-Match` on PUT and DELETE, so it must not back `RED_LEASE_REQUIRED=true`.
