---
"@reddb-io/cli": patch
---

Reduce embedded commit latency by skipping the group commit window for a solitary writer. Under sustained concurrency, gather returning writers into a shared WAL publication and start syncing as soon as the observed group is ready. On Windows, warm appends verify the database file identity with a metadata-only handle.
