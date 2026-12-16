---
"@reddb-io/cli": patch
---

Use upstream Tonic for gRPC with the existing compression formats. Rust integrations that imported types from `reddb-io-tonic` should use `reddb_grpc_proto::tonic` to match the generated client and server. Share hexadecimal, Base64 and decimal formatting across RedDB and count Unicode characters in CLI suggestions.

The Rust JSON API preserves wide integers and stops clamping large numbers to integer limits. Typed integer decoding rejects fractional and out-of-range values. Escape control characters in JSON strings and keys before sending them. The parser now rejects raw U+0000 through U+001F.

JSON inputs with repeated keys are rejected after escape decoding. The outer time-series tag map and inline RQL literals retain their existing last-write-wins behavior. Inline RQL literals normalize raw line breaks to escapes before storage. The fallible JSON writers reject non-finite numbers and malformed decimal tokens. The infallible compact and pretty formatters return JSON null for an invalid document. Scientific integers retain their exact digits. Numeric vector coordinates that overflow to infinity or underflow to zero are rejected. Typed `$bytes` query parameters require canonical padded Base64.
