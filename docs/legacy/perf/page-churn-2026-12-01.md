# Page growth through indexed delete and insert cycles

Both cases started with stopped, checkpointed copies of a 100,000-row paged
database. The control had its primary key and the second case added four
secondary B-trees. Each cycle deleted 8,192 rows in batches of 64, took a
checkpoint and reinserted the same primary keys with fresh values in one
secondary key. The final insert was left in the WAL before a forced exit.
Synchronous durability and a 1 GiB memory budget were used on Windows.

| Case | Initial file | After three cycles and final checkpoint | Additional 16 KiB pages |
| --- | ---: | ---: | ---: |
| Primary key | 44.03 MiB | 50.47 MiB | 412 |
| Four secondary indexes | 99.62 MiB | 108.69 MiB | 580 |

The file continued to grow across all three cycles at the same logical row
count. Process write bytes for the delete, its explicit checkpoint and the
following insert were 312.95, 442.97 and 452.95 MiB with four secondary indexes.
The control recorded 78.09, 79.07 and 84.55 MiB. These are Windows process I/O
counters. They include WAL and data writes and exclude later checkpoint work.
Allocator lock time and physical device writes were not measured.

All rows and secondary key probes agreed live, after process exit and after
checkpoint/reopen. Offline layout and tree scrubs passed with zero findings.
The layout scrub checked page classification and reported that page generation
freshness was outside its verified scope.

The pgrust heap uses a free-space map to find existing pages with enough
room for a new tuple. RedDB's pager instead records ownership before
reassigning whole pages. The churn results motivate measuring retained space
and the reservation work while the allocator holds its lock.
[pgrust free-space map](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/storage/freespace/freespace/src/lib.rs)

```powershell
python bench/query/page_churn.py --binary target/release/red.exe --out $env:TEMP/reddb-page-churn
```

[Raw measurements](../../../bench/results/page-churn-2026-12-01/churn.json)
