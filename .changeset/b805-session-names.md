---
"@reddb-io/cli": patch
---

`SELECT CURRENT_USER`, `SESSION_USER`, `CURRENT_ROLE`, `CURRENT_TENANT` and `USER` return one value also without parentheses. Before, they returned one row for each stored record that the user can read.
