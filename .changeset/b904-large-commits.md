---
"@reddb-io/cli": patch
---

A server starts again after a very large commit. A transaction with more than 1,000,000 statements that write, or one `INSERT` with more than 256 MB of rows, was confirmed and stored in the write-ahead log. After a crash the server then refused to start, with `implausible main WAL action count` or `implausible main WAL payload length`, because it accepted less when reading the log than when writing it. It now reads everything it has written, and a folder that could not be opened for this reason opens again with all its rows. If the log really is damaged, the error now names the position in the log. (B-904)
