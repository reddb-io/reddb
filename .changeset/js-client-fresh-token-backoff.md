---
"@reddb-io/client": patch
---

Back off when the server rejects a session token right after issuing it: the first rejection still logs in again at once, but a replacement rejected before it was ever accepted now waits with exponential backoff and jitter instead of logging in on every operation (50 operations previously cost 51 logins). The session lifetime is measured against the server's `Date` header when it is readable, so a skewed client clock no longer shortens or stretches it; `login()` returns it as `serverDateMs`.
