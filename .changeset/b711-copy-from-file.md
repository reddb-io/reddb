---
"@reddb-io/cli": patch
---

`COPY … FROM '<file>'` stores the same as `INSERT`. Before, it wrote the rows past the checks of the table:

- queries that use an index didn't find the new rows until a restart, and replicas never got them;
- letters such as `é` were stored as `Ã©`, and values in `TEXT` columns such as `00123` as the number 123;
- `DATE`, `TIMESTAMP` and `DECIMAL` values were stored as text or `FLOAT`, defaults as `NULL`;
- `UNIQUE`, `PRIMARY KEY`, `NOT NULL` and `CHECK` weren't checked, and no event was sent;
- `ROLLBACK` didn't undo it.

**If you have loaded files with `COPY … FROM '<file>'`, load them again into a new table.** RedDB can't correct the stored rows afterwards.

Without a header, the values now go to the columns of the table in their order. A row with too many or too few values is refused, and so is the whole file. If a later batch is refused, the error says how many rows are stored. It is also many times faster. Foreign tables on CSV files show letters such as `é` correctly, too (B-711).
