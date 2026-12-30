# reddb-grpc-proto

Generated gRPC protobuf types and tonic client/server stubs for
RedDB. The `.proto` source lives in this crate's `proto/` directory
and is compiled by `tonic-prost-build` at build time.

## Audience

This crate is consumed by:

- `reddb-server` — server-side dispatch handlers.
- `reddb-client` — higher-level Rust client and CLI presentation.

You usually want one of those higher-level crates instead of
depending on `reddb-grpc-proto` directly. The crate exists so the
two sides can share generated types without one depending on the
other (which would form a dependency cycle).

## What's inside

- `proto/reddb.proto` — single source of truth for the RedDB gRPC
  surface (RedDb service, all request/reply messages).
- `src/lib.rs` — `tonic::include_proto!("reddb.v1")` re-exports
  every generated type at the crate root.
- `RedDBClient` — authenticated thin client over the generated tonic stub.

## Runtime types and compatibility

The generated stubs now use upstream Tonic and tonic-prost. If you imported
types from the former reddb-io-tonic package, switch to the re-export below
to keep the same Rust type identity as the generated client and server.

Import runtime types through the stub crate so they always share its identity:

```rust
use reddb_grpc_proto::tonic::{Request, Status, transport::Channel};
```

The gRPC wire protocol, protobuf messages and compression formats are unchanged.

## References

- [Connection strings][conn-strings] — gRPC vs RedWire vs HTTP transports
- [RedWire protocol][redwire] — companion binary protocol

[redwire]: ../../docs/legacy/clients/sdk-compatibility.md#native-binary-wire-redwire
[conn-strings]: ../../docs/legacy/clients/connection-strings.md
