---
"@reddb-io/cli": patch
---

A migration runs its statements as they were written. A `;` inside a text, as in `VALUES (1, 'a;b')`, no longer splits the statement, `'it''s'` no longer breaks it, and `2.0` no longer becomes `2`, which could store a wrong quotient. Create a migration again if it still waits and contains such a value.
