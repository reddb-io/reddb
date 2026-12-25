---
"@reddb-io/cli": patch
---

After a kill in the last step of a save, `/health` no longer answers 503 until the next save (B-1056). No rows were lost, but a load balancer took the server for a broken one. The start now finishes the interrupted step and writes a line into the log.
