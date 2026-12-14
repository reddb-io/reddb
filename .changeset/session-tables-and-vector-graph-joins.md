---
"@reddb-io/cli": minor
"@reddb-io/browser": minor
---

PostgreSQL connections can create private temporary tables with declared columns or populate them from a scalar or single-table SELECT. Temporary tables are scoped to one connection. Explicit transactions and queries mixing temporary and persistent tables remain unsupported.

RQL can join vector search results to graph matches. Paged graph reads now see checkpointed nodes. Signed integer assignments and casts accept surrounding whitespace, and a failed PostgreSQL Bind clears the previous unnamed portal.

Short primary-key UPDATE ranges can use paged hash postings. RedDB also compresses eligible small vector rows, reports checkpoint phase timings, and persists singleton replica relay data with the replay cursor. Standalone databases check legacy UUID uniqueness on open and protect tables with conflicting keys from writes.
