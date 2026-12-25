---
"@reddb-io/cli": patch
---

Bulk loads over RedWire keep the rules of the table (B-1161). The frame for rows that the client has already checked, and the streaming load, stored such rows as they were in a table without a unique key: also without a parent for a `FOREIGN KEY`, with `NULL` in a `NOT NULL` column, against a `CHECK` or with a value of another type, and without filling defaults and generated columns. With a login this was also so for tables with a key. Now a wrong row refuses the load, and columns that are left out are filled as with `INSERT`. Rows stored before are not changed.
