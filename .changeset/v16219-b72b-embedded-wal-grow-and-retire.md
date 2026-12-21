---
"@reddb-io/cli": patch
---

Reduce embedded single-file WAL overflow checkpoint storms during sustained multi-row transaction bursts (`B-72b`) via bounded dynamic WAL region reservation (`2–8 MiB`, clamped under tight memory budgets), coalesce multi-chunk page ownership retirements/detaches in `StoreOwnershipRecorder` behind one durability barrier, and skip redundant WAL sync/truncate calls on already-clean lanes in `truncate_through`.
