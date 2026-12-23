---
"@reddb-io/cli": patch
---

**A vector search in a cluster now finds the nearest vectors of every server.** When a collection has fewer copies than the cluster has servers, no server has all of its vectors. `VECTOR SEARCH` and `SEARCH SIMILAR` compared only those of the server that got the search, so nearer vectors on another server were missing, without an error. Now each server searches the vectors that it owns, and the nearest of all are the answer. If every server has a copy of the whole collection, nothing changes: the server that gets the search answers alone.

A search that starts from a stored vector or from a subquery needs that table on one server. If it has fewer copies than servers, the search is refused, and the message names the table: read the vector first and pass its numbers.
