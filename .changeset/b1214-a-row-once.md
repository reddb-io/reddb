---
"@reddb-io/cli": patch
---

An open transaction no longer sees a row or a document twice when it changes one that another client changed after `BEGIN`. It saw the version from before beside its own. An `UPDATE` that computes also changed the row twice when the transaction had changed it before. No wrong data was stored: the `COMMIT` of such a transaction is refused with a conflict (B-1214).
