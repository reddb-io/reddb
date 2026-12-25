---
"@reddb-io/cli": patch
---

`DELETE … USING`, `UPDATE … FROM` and the source of a `MERGE` now read the fields of documents, as in `DELETE FROM docs d USING orders o WHERE d.id = o.id`. The server refused them with `unknown column`. A name without its table is refused as ambiguous when it can be a field of the documents: `WHERE id = o.id` compared `o.id` with itself and changed every document.
