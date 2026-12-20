---
"@reddb-io/cli": patch
---

Bound untracked memory growth on native KV workloads under bounded disk residency (`B-46`): enforce a budget-scaled byte ceiling (and allocator-pressure retargeting) on retained KV watch payloads in `CdcBuffer`, bypass `PlanCache` for keyed KV/VAULT DSL statements and large mutations so payloads are not retained across 1,000 cached plans, shed resident `KvTagIndex` entries once a bounded KV collection is disk-backed, invoke `checkpoint_before_statement()` across fast-path and direct `KvAtomicOps` writes, and avoid redundant post-write entity clones on non-versioned KV puts.
