---
"@reddb-io/cli": patch
---

Add `M-18` Slice 1 crate-private `#[cfg(test)]` deterministic failure-simulation controller (`deterministic_sim.rs`) with per-instance hooks (zero production overhead, zero global state, zero sleeps), plus deterministic `B-32` mirror durability/retry and `B-33b` multi-actor backfill cutover histories, reference oracles, authoritative replay verification, and negative controls.
