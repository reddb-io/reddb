---
"@reddb-io/cli": patch
---

A new row, node, edge or vector with a name that the server doesn't know is refused over HTTP, gRPC and RedWire, and the message names all of them. Until now the answer was OK and the value was lost. Write the values of a row into `fields`, those of a node or edge into `properties`, and those of a vector into `metadata`. A row or node that a client library sends without these objects still works. (B-1076)
