---
"@reddb-io/cli": patch
---

Fix a stack overflow that could stop the server while it published a generation to the remote backend. The threads that run checkpoints, backups and retention sweeps in the background now have an 8 MB stack instead of the 2 MB default.
