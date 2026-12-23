---
"@reddb-io/cli": patch
---

Events keep going to their queue, however many the server has sent. Until now, after 10 GB of events since the last start, all new events went to the dead-letter queue until a restart, even when consumers had read every earlier event. A queue's `MAX_SIZE` still limits it.
