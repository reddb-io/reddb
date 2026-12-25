---
"@reddb-io/cli": patch
"@reddb-io/sdk": patch
---

When many clients load large `INSERT`s at once, the changed rows between two checkpoints no longer pass what a checkpoint can write as changes. Then it copied the whole table, with every writer waiting. An `INSERT` without room now also waits for the rows that other running `INSERT`s have announced.
