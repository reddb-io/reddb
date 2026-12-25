---
"@reddb-io/cli": patch
---

When many tables change at the same time, a save writes less. It removes the replaced versions of the changed rows in every table first; before, it did so only in the table whose changes began the save.
