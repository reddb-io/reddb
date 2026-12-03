---
"@reddb-io/cli": patch
---

Reject the losing explicit transaction when simultaneous commits update the same row from the same snapshot. This prevents a lost update and duplicate rows in subsequent scans.
