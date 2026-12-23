---
"@reddb-io/cli": patch
---

**Changed status code:** an `INSERT` with more rows than `RED_MAX_BATCH_SIZE` allows now answers HTTP `413 Payload Too Large`. It answered `429 Too Many Requests`, which tells a client to try again later; the same request never helped. If your application looks for `429` here, look for `413` and send fewer rows at a time. Over HTTP the JavaScript driver reports `HTTP_413` instead of `HTTP_429`. The other limits that answer `429`, such as requests per second, are unchanged.
