---
"@reddb-io/cli": patch
---

`PUT CONFIG red.config 'app.color' = 'red'` now returns an error. Before, it answered OK but changed nothing, because the single quotes became part of the name. Use `SET CONFIG app.color = 'red'`. Other config collections work as before.

**Check your setup scripts:** a script with such a line can now stop there. The line never had an effect. Correct it as shown, or remove it to keep the setting as it is.
