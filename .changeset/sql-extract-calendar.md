---
"@reddb-io/cli": patch
---

Return calendar values for `EXTRACT` on dates and timestamps instead of silently returning null. This covers year, month, day, quarter, day of week and ISO day of week, including dates before 1970.
