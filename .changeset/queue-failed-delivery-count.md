---
"@reddb-io/cli": patch
---

A server that stops while it stores a failed queue delivery no longer changes how often the message is delivered. The end of the delivery and its attempt count are now written together, so `MAX_ATTEMPTS` holds after a crash too.
