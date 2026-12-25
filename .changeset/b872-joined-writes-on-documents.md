---
"@reddb-io/cli": patch
---

`DELETE FROM docs d USING orders o WHERE id = o.id` deleted every document of `docs` if the collection had an `ALTER TABLE` before. A name without its table is now refused as ambiguous when it can be a field of the documents. With the name of the table, as in `d.id = o.id`, the statement now works, and so do `UPDATE … FROM` and documents as the source of a `MERGE`.
