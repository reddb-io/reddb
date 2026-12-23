---
"@reddb-io/cli": patch
---

Sending an event to a queue with a `MAX_SIZE` takes less work when many messages wait there: the server no longer loads all of them to count them.
