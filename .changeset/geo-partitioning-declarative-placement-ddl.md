---
"@reddb-io/cli": minor
---

Add declarative geo-partitioning SQL DDL (`CREATE TABLE ... WITH (PRIMARY_REGION, REGIONS, OWNER_REGIONS, REPLICA_REGIONS, SURVIVE, MIN_REPLICAS, MIN_REGIONS, COLOCATE_WITH, LOCALITY, SPREAD_KEY)`, inline `PARTITION BY LIST (...)` partition definitions, `PARTITION BY HASH (...) PARTITIONS N`, and `ALTER TABLE ... [PARTITION <name>] SET PLACEMENT (...)`) with validated cluster placement policy translation.
