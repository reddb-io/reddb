---
"@reddb-io/client": patch
"@reddb-io/cli": patch
---

Preserve the grouping of each condition in chained `where()` calls so an `OR` cannot change which rows the other filters select. Accept `bigint` query parameters in the Node and browser TypeScript declarations. Return large integer values in gRPC query rows as `bigint` without rounding them.

The gRPC server uses exponent notation for large whole-valued floats so clients can distinguish them from integer tokens. Upgrade the server before the JavaScript client when reading these floats. Convert `bigint` values to decimal strings before serializing rows as JSON.
