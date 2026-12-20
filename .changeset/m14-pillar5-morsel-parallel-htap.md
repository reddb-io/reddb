---
"@reddb-io/cli": patch
---

Add morsel-driven parallel vectorized HTAP execution (`M-14` Pillar 5 / `B-14`) across `effective_vcpus` (`1..=32`) with stress-first `HardwareGovernor` coupling (`workers = 1` under `Yielding` or `< 8,192` rows), zero-copy work-stealing morsels in batch/columnar scans, and parallel work-stealing RDCC/radix SQL aggregations.
