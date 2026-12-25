---
"@reddb-io/cli": patch
---

`VECTOR SEARCH` takes parameters: `VECTOR SEARCH docs SIMILAR TO $1 WHERE lang = $2 LIMIT $3`. A program can now send the vector as numbers instead of writing it into the statement, which the server also reads faster. `THRESHOLD`, `IN (...)` and `CONTAINS` take parameters too. Before, only `SEARCH SIMILAR $1 COLLECTION docs` did. A number in the `WHERE` can also have a sign now (`WHERE a = -4`).
