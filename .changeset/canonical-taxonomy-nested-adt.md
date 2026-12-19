---
"@reddb-io/cli": minor
---

Collapse `CollectionModel` into the canonical 8-variant nested `Model(Profile)` ADT (`Table(TableProfile)`, `Document`, `Kv(KvProfile)`, `Graph(GraphProfile)`, `Vector`, `TimeSeries(TimeSeriesProfile)`, `Queue`, `Stream`), remove the redundant `table_profile` field from `CollectionContract`, persist canonical `(model, profile)` pairs with backward-compatible legacy decode, and emit canonical `model` + `profile` from `red.collections` and catalog JSON per ADR 0087.
