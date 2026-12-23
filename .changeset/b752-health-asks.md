---
"@reddb-io/cli": patch
---

`red health` now asks the server instead of only opening a connection: `GET /health/live` with `--http`, the gRPC call `Health` with `--grpc`, and without either option any reaction of the port counts, also on RedWire and PostgreSQL ports. A server that hangs is reported as `unreachable`, with the reason, after about 2 seconds. Before, the Docker image reported it as healthy, because its port still accepted connections. A server that is starting or recovering stays healthy: its HTTP and gRPC ports answer `/health/live` from the beginning. `/health`, `/health/ready` and `/health/startup` still answer only when the start is over.

`red health ready` is new and asks `/health/ready`, so it fails while a server starts. The Helm chart uses it for readiness when `probes.type` is `exec`. Until now that probe asked the same as liveness, and a starting pod could receive requests.
