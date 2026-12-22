---
"@reddb-io/cli": patch
---

Fix `red salvage` failing with "embedded wal region full" when the source file has more than 64 KiB of commits waiting in its log.
