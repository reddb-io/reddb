---
"@reddb-io/cli": patch
"@reddb-io/sdk": patch
---

A `QUEUE PUSH` could stop the whole server when other clients read from the same queue at that moment. The same fault could give two messages the same place in the queue, so that their order was wrong and a group of a `FANOUT` queue could miss one of them. Each place is now given out once.
