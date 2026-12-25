---
"@reddb-io/cli": patch
---

A replica that receives changes faster than it applies them no longer loses a part of them and asks for it again. Until now it logged `stopped following the primary` with a gap, wrote `operator/replication_broken` to the audit log and could show old data for up to 30 seconds, although it went on by itself.
