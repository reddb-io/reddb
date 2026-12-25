---
"@reddb-io/cli": patch
---

A primary that is killed during `REFRESH MATERIALIZED VIEW` no longer has new rows in the view that its replicas never get. The replicas showed the old rows until the next `REFRESH`. (B-1084)
