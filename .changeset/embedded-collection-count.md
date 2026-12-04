---
"@reddb-io/cli": patch
---

Speed up unfiltered COUNT(*) on embedded tables using exact collection metadata when the transaction can see all counted rows. Preserve row visibility checks for other snapshots.
