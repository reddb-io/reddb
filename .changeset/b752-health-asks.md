---
"@reddb-io/cli": patch
---

`red health --http` now asks `/health/live` and `red health --grpc` calls the gRPC Health method. Previously the Docker health check could report success even when a server accepted connections and stopped processing requests. A server that does not answer is now reported as unreachable after about two seconds.

During recovery the server answers liveness probes. The new `red health ready --http` command checks `/health/ready` and fails until the server is ready. Without a protocol option the command still accepts a response from a RedWire or PostgreSQL port. For private TLS endpoints, the check can read the trusted PEM certificate from `REDDB_HTTP_TLS_CERT` or `REDDB_GRPC_TLS_CERT`.
