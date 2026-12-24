---
"@reddb-io/cli": patch
---

Reading and saving large tables needs less CPU: a page of 16 KB is no longer copied each time the server passes it on, and its fingerprint is calculated once per change instead of twice.
