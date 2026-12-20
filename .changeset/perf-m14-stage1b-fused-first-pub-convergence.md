---
"@reddb-io/cli": patch
---

Fuse off-lock first-publication primary and index staging into a single pass, coalesce staged tree and catch-up ownership epochs, and non-blockingly drain the segment mutation journal during off-lock staging so high-concurrency batch write floods converge deterministically without stalling writers or overflowing into synchronous full rebuilds.
