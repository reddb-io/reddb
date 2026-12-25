---
"@reddb-io/cli": patch
"@reddb-io/sdk": patch
---

Keep the rows without a match in a `LEFT`, `RIGHT` or `FULL` join when the other table has a row policy. A row that the policy hides now gives the same answer as a row that does not exist.
