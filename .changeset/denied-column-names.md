---
"@reddb-io/cli": patch
---

If a column is denied for a user, some statements that use the same column name in another place are refused for this user, for example when a view or a document collection is joined with that table. The release notes show how to write them instead. A `JOIN` is refused for a user with a denied or masked column if two tables in it have the same name, or if the alias of one is the name of another, as in `FROM stock x JOIN frozen stock`. Give each table its own alias. Users without a denied or masked column see no change.
