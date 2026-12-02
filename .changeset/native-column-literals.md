---
"@reddb-io/cli": patch
---

Validate SQL literals for native columns and preserve their declared value type during writes. UUID, MACADDR, IPADDR, reference and DECIMAL_TEXT columns now use their native representation. Malformed literals return a conversion error.

Before upgrading a database that stored textual literals in affected columns, recreate the affected tables and their indexes in a fresh database and reload their values through the new writer. Existing rows and index keys are not rewritten on open. Mixing legacy text and native keys can invalidate uniqueness checks.
