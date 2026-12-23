---
"@reddb-io/cli": patch
---

A server with more memory no longer has less room for new rows (B-197). The memory limit is divided among the page cache, new rows, indexes and queries, and this division changes at 4 and at 16 GiB. With a limit of 4 GiB, new rows had half of the memory that they had just below it, and with 16 GiB less than half, so the server wrote checkpoints more often. They now keep that memory. It comes from the part planned for queries, and near the two limits also from the page cache, up to about 6 and 22 GiB. All other limits keep their division.
