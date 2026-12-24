---
"@reddb-io/cli": patch
---

With automatic memory tuning, increasing the memory budget past 4 or 16 GiB preserves the space available for new rows. Query buffers and the page cache grow more gradually near those thresholds. The total memory budget and the serverless defaults stay the same.
