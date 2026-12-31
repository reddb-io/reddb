---
"@reddb-io/cli": patch
---

Shrink distributed `red` release binaries by switching `[profile.release-pgo]` to base `opt-level = "s"` while keeping `opt-level = 3` on hot storage, query execution, parsing, hashing, and compression crates.
