---
"@reddb-io/cli": patch
---

**Changed status code:** an `INSERT` into a database above `RED_MAX_DB_SIZE_BYTES` now answers HTTP `507 Insufficient Storage`, as documented. It answered `429 Too Many Requests`, which tells a client to try again later; that never helped, because the database stays above its limit until it is made smaller or the limit is raised. If your application looks for `429` here, look for `507`. Over HTTP the JavaScript driver reports `HTTP_507` instead of `HTTP_429`, and the Rust client `Engine` instead of `Protocol`. The other limits that answer `429`, such as requests per second, are unchanged.
