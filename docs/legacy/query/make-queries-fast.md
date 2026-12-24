# Make Queries Fast

Which index or setting makes a query fast, with measured examples.

We measured on the published v1.62.24 with a table of 100,000 orders, over HTTP, after a
checkpoint. The times are the median of up to 57 runs on a desktop PC with Windows. Yours will
be different, so compare the two columns, not the numbers alone.

## Do you need an index?

Without an index, the server reads the whole table for each query:

| Rows in the table | One row by email, no index | With an index |
|--:|--:|--:|
| 1,000 | 4 ms | 0.6 ms |
| 10,000 | 24 to 32 ms | 0.5 ms |
| 100,000 | 260 to 330 ms | 0.4 ms |

**A `PRIMARY KEY` column needs no index of its own.** Reading by primary key took 0.4 ms at once.

## Which index?

| You often ask | Create | Without | With |
|---|---|--:|--:|
| `WHERE email = 'ann@example.com'` | `CREATE INDEX i1 ON orders (email) USING HASH` | 274 ms | 0.4 ms |
| `WHERE customer = 42` (20 rows) | `CREATE INDEX i2 ON orders (customer) USING HASH` | 365 ms | 0.6 ms |
| `WHERE status = 'refunded'` (1% of the rows) | `CREATE INDEX i3 ON orders (status) USING HASH` | 312 ms | 20 ms |
| `WHERE created BETWEEN 1000 AND 1099` | `CREATE INDEX i4 ON orders (created)` | 278 ms | 2.4 ms |
| `WHERE customer = 42 ORDER BY created DESC LIMIT 5` | the `HASH` index on `customer` is enough | 289 ms | 0.7 ms |

- **`HASH` is for `=` and `IN`.** It doesn't help with `<`, `>` and `BETWEEN`.
- **`BTREE`, the default, is for ranges,** and also works for `=`. After you create it, call
  `POST /checkpoint` once while no updates are running. Until then, a range can read the
  whole table.
- **An index helps when the query needs a small part of the rows.** A range over 5% of the rows
  took 340 ms with and without an index.
- **A `BITMAP` index made none of these queries faster** in our tests, so use `HASH` for a
  column with few different values.
- **Each index costs time and disk space.** Loading the 100,000 rows took 1.7 seconds without
  an index, 2.5 seconds with three `HASH` indexes, and 4 seconds with four `BTREE` indexes. The
  database grew from 33 MB to 55 MB and 77 MB.

## Queries that no index makes fast yet

Write them in another way.

### The newest rows of a table

`ORDER BY … LIMIT` reads the whole table, also with an index on the column. Add a lower limit
that you know, for example yesterday:

```sql
CREATE INDEX i4 ON orders (created);

-- 310 ms
SELECT id, created FROM orders ORDER BY created DESC LIMIT 10;

-- 2.4 ms
SELECT id, created FROM orders WHERE created >= 99900 ORDER BY created DESC LIMIT 10;
```

If you get fewer than 10 rows, ask again with a lower limit.

### JOIN for a few rows

A `JOIN` reads both tables completely. For a few rows, read the second table in a subquery:

```sql
CREATE INDEX i2 ON orders (customer) USING HASH;

-- 1,426 ms
SELECT o.id FROM orders o JOIN customers c ON o.customer = c.id WHERE c.id = 42;

-- 2 ms
SELECT id FROM orders WHERE customer IN (SELECT id FROM customers WHERE id = 42);
```

**This gives the same rows only if you need no column of `customers` and each order has at most
one customer,** as with a primary key. If several rows of the second table match, a `JOIN` returns
the order several times and `IN` only once. Read the columns of `customers` with a second query.
By primary key, it took less than 1 ms.

### Text that starts with something

`LIKE 'ann%'` reads the whole table. Write it as a range. The upper limit is the same text with
its last letter replaced by the next one:

```sql
CREATE INDEX i1 ON orders (email);

-- 295 ms
SELECT id FROM orders WHERE email LIKE 'ann%';

-- about 1 to 5 ms
SELECT id FROM orders WHERE email >= 'ann' AND email < 'ano';
```

This finds upper and lower case separately, as `LIKE` does.

### Count the rows of one group

`COUNT(*)` with a condition that fits many rows took about 400 ms. Counting all groups at once
took about 10 ms:

```sql
SELECT status, COUNT(*) FROM orders GROUP BY status;
```

`SELECT COUNT(*) FROM orders` and `SUM` over a whole column are fast too, about 10 ms. The first
such query after a start takes longer.

## Documents

An index on a field of a document works as in a table. With 50,000 documents, reading one by
email took 36 ms without an index and 0.5 ms with `HASH`.

**An index on a nested field, such as `address.city`, didn't make the query faster.** Store a
field that you search often at the top level of the document.

## Vectors

**Use the default search.** With 20,000 vectors of 128 numbers, it took 1.9 ms.
`MODE APPROXIMATE` took 5.7 ms.

## Keep transactions short

**End each transaction with `COMMIT` or `ROLLBACK`.** While a transaction is open, even an idle
or read-only one, queries on other connections can't use indexes and read the whole table. The
results stay right. With 200,000 rows:

| On another connection | Nothing open | One idle `BEGIN` |
|---|--:|--:|
| One row through an index | 0.15 ms | 588 ms |
| `SELECT ... LIMIT 1` | 0.40 ms | 160 ms |
| `UPDATE` of one value | 0.42 ms | 564 ms |

Give a connection back to the pool only after `COMMIT` or `ROLLBACK`, also after an error.

**Inside `BEGIN ... COMMIT`, queries don't use indexes either.** Every `SELECT` and every
`UPDATE` with a `WHERE` reads the whole table. Run single statements without `BEGIN`, and use a
transaction only where several changes belong together. Check whether your framework or ORM opens
a transaction for every request.

## Writes

**Send many rows in one `INSERT`.** This made more difference than anything else on this page:

| 2,000 rows | Rows per second |
|---|--:|
| One row per `INSERT`, one after the other | about 900 to 1,600 |
| One row per `INSERT`, 8 requests at the same time | about 3,000 to 6,000 |
| 100 rows per `INSERT` | about 40,000 to 75,000 |
| 1,000 rows per `INSERT` | more than 150,000 |

We used the default durability, so each answer came after the write to disk.

How many rows fit in one `INSERT` [depends on the number of columns](./insert.md#multiple-rows):
100 rows fit in tables with up to 25 columns. For a large import,
[use bulk requests](./insert.md#large-imports).

**A `UNIQUE` column other than the primary key needs a `HASH` index.** Otherwise, inserts into a
large table [get slow](../reference/limitations.md#known-issues):

```sql
CREATE UNIQUE INDEX users_email ON users (email) USING HASH;
```

## Check your own query

Measure it with your own data and a new value each time. The server can answer the same query
text from memory, so a second run can look fast although the query isn't.

**Don't use `EXPLAIN` to see whether an index is used.** At the moment it shows `index_seek`
for tables without an index too.

## See also

- [CREATE INDEX](./create-index.md)
- [Known issues](../reference/limitations.md#known-issues)
