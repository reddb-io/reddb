---
"@reddb-io/cli": patch
---

`SET CONFIG` now returns an error for `SECRET('...')`, `PASSWORD('...')` and JSON objects. Before, it answered "config set" but stored only a placeholder, such as `***`, so the value was lost. Use `SET SECRET` for secrets, and set the keys of an object one by one.
