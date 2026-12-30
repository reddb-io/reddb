---
---

Add additive Wave 9 protobuf fields to RedDbSupervisor (region_id, indexed_lsn, ClusterTopologyRange ordered bounds, ClusterForwardRequest causal/op-dedup/partial fields, mirror durability/committed LSN) and wire live ProbeRangeCursor and FetchRangeWalTail gRPC RPCs for ADR 0089 Steps 3-7.
