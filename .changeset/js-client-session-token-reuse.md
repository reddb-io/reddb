---
"@reddb-io/client": patch
---

Stop routed connections from repeating password logins. A connection now exchanges `username`/`password` for a session token once and reuses it for topology discovery, endpoints, replicas and streams until shortly before it expires (renewal is single-flight, and an auth rejection triggers at most one re-login). Discovery reuses the open connection instead of dialing a new authenticated one every 30 seconds, and failed refreshes back off exponentially with jitter. `login()` maps HTTP 429 to `AUTH_LOGIN_RATE_LIMITED` with `status` and `retryAfterMs` (from `Retry-After`), and no new login is attempted before that window ends.
