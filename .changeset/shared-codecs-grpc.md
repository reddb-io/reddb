---
"@reddb-io/cli": patch
---

Use upstream Tonic for gRPC with the existing compression formats. Rust integrations that imported types from `reddb-io-tonic` should use `reddb_grpc_proto::tonic` to match the generated client and server. Share hexadecimal, Base64 and decimal formatting across RedDB and count Unicode characters in CLI suggestions.
