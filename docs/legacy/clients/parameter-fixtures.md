# Parameter Fixture Conformance

`tests/fixtures/conformance/redwire/params/manifest.json` is the canonical
fixture manifest for RedWire `QueryWithParams` and gRPC `QueryValue`
parameter encoding.

The manifest pins:

- one encoded value for every RedWire `Value` / gRPC `QueryValue` tag: null,
  bool, int, float, text, bytes, vector, json, timestamp, and uuid
- boundary values for i64, non-finite and subnormal f64, empty bytes, nested
  canonical JSON, timestamp max, uuid bytes, empty vector, and f32 vector bytes
- full `QueryWithParams` and gRPC `QueryRequest` payload fixtures, including
  the SQL header/request field and back-to-back/repeated parameter values

Exact numerics on JSON body transports are specified in
[`POST /query`](../api/http.md#exact-numeric-body-representation). RedWire
`QueryWithParams` keeps the binary `Int(i64)` and `Float(f64)` tags; exact
integers or decimals that cannot fit those tags must ride JSON body surfaces
with the `$int`, `$uint`, or `$decimal` envelopes rather than being coerced to
`Float`.

When adding or changing a wire `Value` variant:

1. Add a new manifest entry with a stable `name`, `kind`, and lowercase
   `redwire_hex`, and `grpc_hex`.
2. Add at least one query payload fixture if the change affects the
   `QueryWithParams` frame layout or gRPC `QueryRequest` serialization.
3. Update each official driver conformance test to construct the native value
   for the new fixture name and assert byte-identical output.
4. Run the language test for every driver touched plus
   `cargo test -p reddb-io-wire --test params_fixtures`.

The CI `Driver Param Conformance` job currently runs the shared manifest
against the Rust gRPC client, JS, Go RedWire/gRPC, Java, Kotlin, .NET, Dart,
PHP, Zig, and C++ codecs. Other driver tests should use the same manifest
rather than copying expected bytes inline.
