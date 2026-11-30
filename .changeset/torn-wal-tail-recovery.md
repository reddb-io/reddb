---
"@reddb-io/cli": patch
---

A store killed while it writes its WAL during a checkpoint opens again. The file then ends inside a page image, an ownership record or a commit batch; none of those is acted on before it is durable, so recovery treats the WAL as it was before that frame and undoes the pending checkpoint, instead of refusing to open ("incomplete WAL prevents ownership recovery").
