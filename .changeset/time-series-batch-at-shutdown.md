---
"@reddb-io/cli": patch
---

An autocommit `INSERT` into an unversioned time series now makes all its points visible together. Previously, if the server shut down during the statement, the primary could save the first points while the replicas received none.
