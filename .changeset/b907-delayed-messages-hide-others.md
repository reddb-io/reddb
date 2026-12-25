---
"@reddb-io/cli": patch
---

`QUEUE READ` finds a message that is due behind delayed ones. It looked only at the first messages of the queue: with `COUNT 1`, two delayed messages at the front made it answer "empty" until they were due (B-907).
