---
"@reddb-io/cli": patch
---

Replicate and route `Config`, `Queue`, `HLL`, `Sketch`, and `Filter` deterministically across Primary/Replica and sharded Cluster nodes (including read-only `QUEUE LEN`/`PEEK`/`PENDING` on replicas and prepared-statement execution), retain displaced owner bases during open dynamic-cluster RF vacancies, and bound concurrent inbound range snapshot applies.
