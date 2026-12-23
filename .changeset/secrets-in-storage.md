---
"@reddb-io/cli": patch
---

Check `SECRET()` and `PASSWORD()` values before they are stored. A bulk client that sends plain text for a `PASSWORD` column gets an error. Add the command `red repair-secrets`.
