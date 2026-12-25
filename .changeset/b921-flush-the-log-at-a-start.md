---
"@reddb-io/cli": patch
---

The server starts again when a killed process is followed by a power cut. If a process was killed between the write of a large `INSERT` and its flush, the next start read those rows but did not flush them. A power cut after the next confirmed rows could then leave a gap in the log, and the server refused to start. The server now flushes the log once when it opens it. After a failed flush of the data file it also accepts no more writes until it is started again.
