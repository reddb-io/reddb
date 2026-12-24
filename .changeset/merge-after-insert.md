---
"@reddb-io/cli": patch
---

`MERGE` works again after an ordinary `INSERT`. Before, one `INSERT` into any table could make every `MERGE` answer "finish active transactions before moving branch history", although no transaction was open. A `MERGE` is still refused while a transaction is open.
