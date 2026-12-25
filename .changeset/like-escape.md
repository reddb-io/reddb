---
"@reddb-io/cli": patch
---

`LIKE` now reads a backslash as `ILIKE` and PostgreSQL do: it takes the next character as it is. `note LIKE '50\%'` finds `50%`. Before, it found `50\` followed by any text. To search for a backslash, write `\\\\` in SQL text, or `\\` in a parameter.
