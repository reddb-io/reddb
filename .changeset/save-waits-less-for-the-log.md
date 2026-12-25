---
"@reddb-io/cli": patch
---

Writes wait less for a slow disk while the server saves. A save wrote two kinds of notes into the log and waited for the disk each time, while all writes stood still. It now waits only once, together with the rest.
