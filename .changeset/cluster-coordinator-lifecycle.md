---
"@reddb-io/cli": patch
---

Detaching or replacing a cluster coordinator no longer hangs when the server releases its last reference. A delayed stop from the previous supervisor now leaves the new coordinator in place.
