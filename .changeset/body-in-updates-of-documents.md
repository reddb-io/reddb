---
"@reddb-io/cli": patch
---

`UPDATE docs SET body.note = 'b'` changes the field `note` of a document and keeps the rest (B-1028). Before, the new value was stored in a second object, and `body` in every later answer showed only that object. The same is true for `ON CONFLICT DO UPDATE SET body.note = …`, for `UPDATE … FROM`, and for a `PATCH` by row ID with `{"fields": {"body": {…}}}`. If a document has a field `body` of its own, write `body.body.note` for a field in it. `SET body._ttl`, `body._ttl_ms` and `body._expires_at` are refused: write `SET _ttl = …` to set how long a document lives.
