---
"@reddb-io/cli": patch
---

Over the PostgreSQL protocol, a field of documents that holds several kinds of values is announced with a type that fits all of them: `numeric` for whole and decimal numbers together, `text` for everything else. Before, the first value decided, and psycopg2 refused the whole answer (B-1185).
