---
"@reddb-io/cli": patch
---

The server starts again after a power cut in the middle of a write. A disk can store the parts of a write in any order, so a power cut can leave a gap in the last write to the write-ahead log. Nobody was told that this write is stored, but the server took the gap for damage and refused to start, for example with `WAL record checksum mismatch`. It now drops this one write and starts with everything it has confirmed. (B-909)

The other way round, some damage was taken for the end of the log: with a damaged length in a record, the server started without the confirmed writes behind it. It now refuses to start, leaves the log as it is, and names the position in the log. (B-910)

To tell these cases apart, each write to the log begins with a mark of 33 bytes. Going back to an older version works: it reads the marks and skips them.
