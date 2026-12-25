---
"@reddb-io/cli": patch
---

When the first point of a new series was added in a transaction, later points of this series could lose their tags after a crash, or show the tags of another series, if the transaction was rolled back or still open. The series is now saved at once.
