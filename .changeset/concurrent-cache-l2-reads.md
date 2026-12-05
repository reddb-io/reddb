---
"@reddb-io/cli": patch
---

Allow concurrent internal Blob Cache L2 reads, avoid redundant payload copies, and prevent in-flight reads from promoting an invalidated or replaced value.
