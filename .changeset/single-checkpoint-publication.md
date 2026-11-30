---
"@reddb-io/cli": patch
---

A checkpoint publishes its data and its physical metadata in one catalog publication instead of two.

- Each checkpoint of a disk-paged store used to publish twice: the data, then the physical metadata alone, paying the fixed cost of a publication (format fence, ownership records, catalog switch, manifest and header, their fsyncs) a second time. The metadata is now written before the data publication and goes out with it; nothing in it depends on the data publication. Writes committed after the checkpoint's cut stay in the WAL until the next checkpoint.
