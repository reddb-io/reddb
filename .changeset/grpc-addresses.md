---
"@reddb-io/cli": patch
---

`red connect` and a replica take `host:port`, `grpc://` and `http://` as the address of a server over gRPC. `red connect` refuses another scheme with a message.
