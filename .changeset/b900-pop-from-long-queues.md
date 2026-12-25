---
"@reddb-io/cli": patch
---

`QUEUE POP` takes about the same time with many waiting messages as with few. It listed every waiting message for each command, and the next `QUEUE PUSH` had to find the ends of the queue again. `QUEUE POP … COUNT n` is now one write instead of `n`, and a `QUEUE PUSH` into a queue with `MAX_SIZE` counts the messages only near the limit (B-900).

A `QUEUE READ` at the same moment can no longer get the message that a `QUEUE POP` takes (B-900).

In a queue with more waiting messages than the server keeps in memory (262,144 by default), new messages no longer come before older ones (B-900).
