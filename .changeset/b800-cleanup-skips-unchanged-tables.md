---
"@reddb-io/cli": patch
---

The cleanup of old row versions no longer reads tables that did not change (B-800). It went over every row of every table again and again, also on a server that only answered reads. That took processor time from the reads, and on a database larger than the memory it kept reading the disk. Now one complete pass that finds nothing is enough until the table changes or a transaction that still needed an old version ends. After a restart, each table is read once.
