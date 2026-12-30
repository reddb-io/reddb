---
---

Retry `EINTR` in-place at the `HttpEdgeClient` transport layer instead of replaying `POST` requests, and drain `BufferedPool` synchronously when stopping a background HTTP server.
