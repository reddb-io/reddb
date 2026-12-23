---
"@reddb-io/cli": patch
---

`ALTER COLLECTION … SET RETENTION` now works for a time series: points inserted after the statement are deleted when the period ends. Points that are already stored keep the lifetime they have, and the answer of the statement shows how to delete the older ones.

**Run again after the upgrade:** `ALTER COLLECTION … SET RETENTION` on a time series, if you ran it with an earlier version. Until then it still deletes nothing. The new column `retention_status` in `red.retention` shows for each collection whether the server deletes by its retention (`active`) or only stores it (`stored`).

`RETENTION 0` now means no retention, and the answer says so. Before, it could delete everything. Scripts and databases with a 0 go on working. A negative retention is refused.

`POST /logs/{name}/retention` now deletes old entries when the request says which ones to keep, with `{"days": 7}` or `{"max_entries": 100000}`. It needs the right to read and to delete in that collection. Without a body it deletes nothing, as before, and the response says so.
