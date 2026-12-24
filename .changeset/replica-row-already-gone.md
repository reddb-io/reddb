---
"@reddb-io/cli": patch
---

A replica no longer stops following its primary when a queue message is consumed at the moment it is added. A replica that has stopped for this reason goes on when its primary is updated.
