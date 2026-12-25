---
"@reddb-io/cli": patch
---

`CREATE VIEW`, `DROP VIEW` and other definitions no longer wait for seconds, or give up after 5 s, beside reads of the same table or view that overlap: new reads let a waiting definition go first for at most 0.1 s in each second, so one long read does not stop the others (B-1093).
