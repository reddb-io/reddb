---
"@reddb-io/cli": patch
---

A checkpoint writes only the vectors, graph nodes and edges that changed. Before, it wrote the whole collection again each time, so inserts became slower as a collection grew.
