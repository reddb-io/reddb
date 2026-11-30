---
"@reddb-io/cli": patch
---

A lookup by key through a paged HASH index no longer waits for a checkpoint. It took the publication lock to see the published index and the in-memory overlay together, so every SELECT, UPDATE or DELETE by key that arrived during a checkpoint waited for the whole of it (about 1 s on STG platform-db, every 5 minutes). It now reads the published postings without that lock and checks a generation the checkpoint bumps before it resets the overlay; it falls back to the fenced lookup whenever that read cannot vouch for its answer.
