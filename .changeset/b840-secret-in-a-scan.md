---
"@reddb-io/cli": patch
"@reddb-io/sdk": patch
---

A `DELETE` or another statement with `$secret` in its condition could block for good when another client wrote to the same table at that moment, and every later statement on that table waited too. A statement now looks its secrets up once, before it reads a row, and writes one entry to the audit log. If the lookup fails, the statement fails and changes nothing.

`EMBED()` with a constant text asks the AI provider once for each statement and no longer keeps rows locked while it waits.

On large tables, and for clients that use RedWire, a condition with `$secret` no longer misses rows.
