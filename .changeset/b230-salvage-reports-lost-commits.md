---
"@reddb-io/cli": patch
---

Fix `red salvage` reporting "0 skipped region(s)" when it had to leave commits out because the log of the source file is damaged. The report now lists every skipped region, with the reason.
