---
"@reddb-io/cli": patch
---

`ALTER TABLE ... RENAME COLUMN` now renames the column in the existing rows too. Before, they showed `NULL` under the new name. The rename is refused, with the reason, when neither name exists, the new name is taken, or an index, a row policy or another setting still uses the column. The answer names the views that have to be created again.
