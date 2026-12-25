---
"@reddb-io/cli": patch
---

The server says so in its log when the file of the write-ahead log ends before its last write does, for example after a copy that stopped early. The warning has the number of missing bytes and says that this write can have been confirmed. The server still starts, without the rest of the write. (B-1017)
