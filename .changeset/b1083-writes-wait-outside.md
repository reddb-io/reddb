---
"@reddb-io/cli": patch
---

Reads keep running while a checkpoint holds many writers. A write that arrives during a checkpoint waits in its connection, and a write that already runs lends its execution slot to others until the checkpoint lets it go on. With more writers than execution slots, reads used to wait for the end of the checkpoint.
