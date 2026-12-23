---
"@reddb-io/cli": patch
---

Insert batches need less CPU: the server searched the whole text of every statement about a dozen times for single words, byte by byte (B-697). The searches now jump from one possible first letter to the next, and those that can't find anything in a write are gone. What the slow log hides doesn't change.
