---
"@reddb-io/cli": patch
---

Keep outstanding deliveries valid when a volatile FANOUT acknowledgment fails to write. Previously, the failure could cancel active deliveries in other groups on the same queue.
