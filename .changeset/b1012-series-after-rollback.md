---
"@reddb-io/cli": patch
---

When the first point of a new series was added in a transaction that was rolled back, later points of this series could lose their tags after a crash, or show the tags of another series. The series is now saved in any case.
