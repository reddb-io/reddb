---
"@reddb-io/cli": patch
---

Stage volume-only initial paged table publication off-lock via a coalesced background worker with bounded multi-pass catch-up and structured publication/staging telemetry (`M-14` Stage 1), eliminating foreground `vault_publication_lock` stalls when large tables cross initial disk publication.
