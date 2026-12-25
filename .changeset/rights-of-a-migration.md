---
"@reddb-io/cli": patch
---

A migration runs with the rights of the user who stored it, and `author` names that user. `APPLY MIGRATION *` leaves out a migration that names no such user, which is every one from v1.62.26 or older: read it with `EXPLAIN MIGRATION`, then apply it by its name.
