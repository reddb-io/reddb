---
"@reddb-io/cli": patch
---

A mistake in a statement about a view, schema, sequence, policy, foreign server, foreign table or savepoint now tells the reason to every client, for example "view v already exists". Before, RedWire and PostgreSQL clients only read "internal error; see the server log", and HTTP answered 500. HTTP now answers 400 or 404, and the PostgreSQL port gives the same codes as PostgreSQL, such as 42P06 for a schema that already exists.
