---
"@reddb-io/cli": patch
---

`durability.mode = strict` is faster with several writers (B-663). Every write is still on disk before its answer. Writers that arrive while the disk is busy now share the next write instead of waiting for one of their own. A single writer waits for nobody.
