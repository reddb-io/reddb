---
"@reddb-io/cli": patch
"@reddb-io/browser": patch
---

Keep the native HTTP and gRPC connection wrapper out of WebAssembly builds so RedDB Browser compiles without Tokio TCP sockets.
