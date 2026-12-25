---
"@reddb-io/cli": patch
---

The limit per caller (`RED_MAX_QPS_PER_CALLER`) counts requests over HTTP, gRPC, PostgreSQL and RedWire. Health probes, traffic between servers, and `COMMIT` or `ROLLBACK` never wait for it.
