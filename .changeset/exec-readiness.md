---
"@reddb-io/cli": patch
---

With `probes.type=exec`, the Helm chart now runs `red health ready` for readiness. This keeps pods out of traffic until the server can serve requests. The startup and liveness commands stay the same. Older images treat the new command as `red health`.
