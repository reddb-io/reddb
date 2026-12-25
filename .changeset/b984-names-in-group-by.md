---
"@reddb-io/cli": patch
---

A name in `GROUP BY` is now a column of the table first, and only then a name of the `SELECT` list, as in PostgreSQL. **This changes answers without an error:**

- `SELECT TIME_BUCKET('1h', ts) AS ts, AVG(v) FROM t GROUP BY ts` groups by each single `ts` of the table. Before, it gave one row for each hour. For hours, use another name: `SELECT TIME_BUCKET('1h', ts) AS hour, AVG(v) FROM t GROUP BY hour`. `GROUP BY TIME_BUCKET('1h', ts)` works too.
- `SELECT UPPER(name) AS name, COUNT(*) FROM t GROUP BY name` groups by the column `name` in the same way.

The name of the `SELECT` list still counts where the column can't be meant, because the `SELECT` list would then read a column that is not grouped: `SELECT id AS name … GROUP BY name` groups by `id`. `ORDER BY name` takes the name of the `SELECT` list first, as before.

`HAVING` follows the same rule:

- A grouped column wins. `SELECT MAX(v) AS name … GROUP BY name HAVING name = 'ana'` compares the column. Before, it compared the maximum.
- `SELECT SUM(v) AS v … HAVING v > 20` still compares the sum, because `v` is not grouped.
- A column that is neither grouped nor a name of the `SELECT` list is an error. Before, such a condition removed every group.

The `SELECT` list can compute with grouped columns: `SELECT UPPER(name) … GROUP BY name` was refused.

A collection of documents does not say which fields it has. There, a name is a field if the `SELECT` list reads it.

(B-984)
