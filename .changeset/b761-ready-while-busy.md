---
"@reddb-io/cli": patch
---

One slow statement no longer takes a server out of service (B-761). `/health/ready` answered 503 while a statement ran for longer than 30 seconds over HTTP or RedWire, so Kubernetes and load balancers sent no more requests to that server. It answers 200 now and lists the late statements in `overdue_executions`. It answers 503 only while late statements occupy every place for statements.

Three more states of a working server no longer give 503:

- In a cluster, `/health/ready` waits only for the copies of the start. A range that is copied later doesn't take the server out of service.
- `/health/startup` answers 200 as soon as the server itself has started. Kubernetes restarted a server whose first copies took too long.
- A replica that couldn't store the last changes tries again by itself (`relay_error`). It stays in service meanwhile, like every replica that is behind.
