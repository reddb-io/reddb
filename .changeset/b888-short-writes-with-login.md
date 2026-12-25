---
"@reddb-io/cli": patch
---

A one-row `UPDATE` by key and a one-row `INSERT`, sent with parameters, take the short way through the server also with a login, on a primary, and while another connection has a transaction open. Before, each of these sent every such write through the full executor. The rights of the caller are checked on every execution (B-888).

The change event of such an `UPDATE` now names the same row number as every other `UPDATE`, and a primary sends its replicas one record for it instead of two (B-888).
