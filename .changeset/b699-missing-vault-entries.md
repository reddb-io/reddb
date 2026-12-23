---
"@reddb-io/cli": patch
---

`VAULT DELETE`, `VAULT PURGE` and `DELETE SECRET` of a name that doesn't exist now say so and store nothing. Before, `VAULT DELETE` and `DELETE SECRET` reported success and stored a deleted entry with that name. They are still no error, so a script can delete twice. `VAULT ROTATE` of a missing or deleted entry is an error now, because it created a new entry without saying so. Use `VAULT PUT` to create one.
