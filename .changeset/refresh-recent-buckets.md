---
"@reddb-io/cli": minor
---

Pass a lookback duration to `CA_REFRESH(name, '2m')` or `CA_REFRESH(name, now_ns, '2m')` to include late samples in recent buckets as each refresh advances. The job limit covers both the lookback and new buckets. Lookback returns `NULL` if the job limit is shorter than one bucket or the statement lacks a current, unfiltered autocommit snapshot.
