---
"@reddb-io/cli": patch
---

Replace inverse-seconds cursor stepping in `HealthAwareRouter` with normalized smooth weighted round-robin strictly over the already-filtered eligible replica subset (eliminating 1,000–4,000-request burst runs, `256/0` cold-start skew, and first-eligible remapping skew on filtered topologies), add per-router initial phase offsets so independent clients stagger cleanly at startup, and wire client routing/causal/topology regression tests into CI (`B-61`).
