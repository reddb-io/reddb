---
"@reddb-io/cli": minor
---

Implement ADR 0087 Phase 3A: add typed collection profile/strategy enums (`TableProfile`, `KvProfile`, `GraphProfile`, `TimeSeriesProfile`, `VectorIndexStrategy`) and `CollectionModel::Stream`, move `blockchain` (`TableProfile::Ledger`) and `vector.turbo` (`VectorIndexStrategy::Turbo`) out of hidden `red.config` markers onto `CollectionContract` (with read-only legacy fallback), and expose trailing `profile` and `traits` columns in `red.collections` and catalog JSON.
