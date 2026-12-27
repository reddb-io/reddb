---
"@reddb-io/client": patch
---

Preserve the grouping of each condition in chained `where()` calls so an `OR` cannot change which rows the other filters select. Accept `bigint` query parameters in the Node and browser TypeScript declarations. Return large integer values in gRPC query rows as `bigint` without rounding them.
