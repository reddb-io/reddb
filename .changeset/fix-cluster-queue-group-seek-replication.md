---
"@reddb-io/cli": patch
---

Fix `QUEUE GROUP CREATE` and `QUEUE GROUP SEEK` in Sharded Cluster mode: route `GroupCreate` as cluster DDL so consumer groups replicate idempotently to all data peers, execute `GroupSeek` authoritatively on the queue's range owner under the owner fence and broadcast the resolved deterministic position watermark to all peers (eliminating `commit_uncertain: range WAL captured 0 of 1 affected rows`), and preserve `known_ddl_sqls` on non-`DROP` DDL broadcasts so `CREATE QUEUE` stays cached for bootstrapping/rejoining nodes.
