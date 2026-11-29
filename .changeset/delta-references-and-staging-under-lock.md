---
"@reddb-io/cli": patch
---

A load into a large table no longer loses its delta on a store with a small page cache. The WAL references a delta is proven from were kept within a byte budget that, on a 256 MiB store, held about 4,300 rows: fewer than the delta. One statement arriving just under the volume trigger went past it, the references were dropped, and the next checkpoint copied the whole table. The references of one full delta are now always kept.

A checkpoint taken at the start of a statement no longer stages that copy in durable batches while holding the publication lock: on a 362,000-row table it held every reader and writer of the store for minutes, and began again after each restart. It copies the collection itself, the same wait and many times shorter, and a staged copy now logs the collection and the reason.

A checkpoint that does copy a table rebuilds its indexes in sorted runs however many it takes. Past the first run (about 120,000 rows on a 256 MiB store) every index entry was written one at a time: copying a 172,800-row table rebuilt its indexes for 14.3 s with every writer waiting, and takes 3.8 s.
