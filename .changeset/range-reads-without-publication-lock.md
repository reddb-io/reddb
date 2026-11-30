---
"@reddb-io/cli": patch
---

Range and IN reads through a paged BTREE index no longer wait for a checkpoint, and a checkpoint no longer waits for them: the postings and the overlay are read without the publication lock and checked against a generation the checkpoint bumps before it retires the overlay, and the candidate rows are read with no lock held. A range with no key between its bounds (`BETWEEN 5 AND 3`) answers no rows instead of panicking once a row of the table is resident.
