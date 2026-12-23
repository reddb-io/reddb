---
"@reddb-io/cli": patch
---

A `CREATE` in a sharded cluster no longer fails when the leader changes at that moment. It waits for the new leader, up to 5 seconds. The error for a leader change no longer says `quorum unavailable (acks=0 …)`.
