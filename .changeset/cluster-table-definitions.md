---
"@reddb-io/cli": patch
---

Keep the rules of a table on every server of a cluster. A server that was away during a `CREATE`, or that came back with an empty disk, made the table from the first row it received, without `DEFAULT`, `UNIQUE` and `PRIMARY KEY`, and did not find queues. The definition is now kept together with the placement, and such a server creates the table from it before it uses it. If it cannot, it refuses to read or write that table. A `CREATE` that the cluster refuses leaves nothing behind and can be repeated.
