---
"@reddb-io/cli": patch
---

On Windows, a single embedded writer can reuse its validated snapshot across WAL commits while it holds the same file protected from other writes. Opening and recovery still verify the snapshot checksum.
