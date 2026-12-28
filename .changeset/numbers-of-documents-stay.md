---
"@reddb-io/cli": patch
---

An `UPDATE` or a `PATCH` of a document no longer changes the numbers in its other fields. A number beyond 64 bits, or with more digits than a floating-point number holds, was stored as the object `{"$decimal": "..."}` when any field of the document changed: the digits stayed, but `WHERE` no longer found it. `SET n = 9007199254740993` and larger numbers had the same fault, and so had `red dump`. A `PATCH` with `operations` on a table no longer writes the columns that it doesn't name. Documents that already have such an object keep it until the field is set again.
