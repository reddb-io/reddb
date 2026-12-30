---
"@reddb-io/cli": minor
---

Implement production Durable Streams (`CREATE STREAM`, `STREAM APPEND/READ/GET/LEN/SEEK/TRIM/COMPACT/ACK/NACK/GROUP`, transactional SQL `INSERT INTO <stream>` and `TABLE LEFT JOIN STREAM`, opt-in atomic CDC via `WITH EVENTS ... TARGET STREAM`, universal typed payloads including `VECTOR(...)` and `BLOB`, durable consumer groups with cooperative rebalance, Kafka `read_committed` LSO visibility, live `WAIT` tailing, `red.stream_*` virtual views, Prometheus `/metrics`, and Express Binary RedWire opcodes `0x37..=0x3B` with `StreamSubscribe` server push).
