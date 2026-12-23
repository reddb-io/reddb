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

Two things change on purpose:

- **A file in which a row has too many or too few values is refused completely**, before the first row is stored. Before, missing values became `NULL`, and extra values went into new columns such as `c3`.
- **Without a header, the values go to the columns of the table in their order.** Before, they went into new columns `c0`, `c1` and so on.

The rows are stored in batches of 2,000. If a batch is refused, for example because of a duplicate, the error says how many rows of the file are stored; between `BEGIN` and `ROLLBACK`, none stay. It is also faster: 143,000 to 155,000 rows per second instead of 8,400 to 8,700 for a table without an index, and 29,700 to 34,200 instead of 8,400 to 8,900 with an index on an ascending `id`. Foreign tables on CSV files show letters such as `é` correctly, too (B-711).
