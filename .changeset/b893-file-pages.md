---
"@reddb-io/cli": patch
---

A server with a memory limit (cgroup v2) no longer counts file pages that the kernel can give back as its own memory. Before, reading data larger than the limit looked like memory pressure, and the server made its own caches smaller although it had free memory (B-893).
