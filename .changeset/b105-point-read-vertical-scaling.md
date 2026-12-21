---
"@reddb-io/cli": patch
---

Eliminate remaining global lock and shared-atomic contention on concurrent point-read hot paths across execution admission, query audit eligibility checks, query-buffer headroom admission, and published secondary hash index lookups.
