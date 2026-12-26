---
"@reddb-io/cli": patch
---

The Rust client and `red_client` return whole numbers beyond 9,007,199,254,740,991 as numbers over HTTP, RedWire and gRPC. Until now a program got the text `{"$int":"9007199254740993"}`. Decimals come as their digits. From an embedded database, the client returned a `DECIMAL` without its decimal point: 123.4567 came as 1234567. Very large floating-point numbers over gRPC stay floating-point numbers (B-1168).
