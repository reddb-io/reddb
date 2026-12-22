---
"@reddb-io/cli": patch
---

Commits confirmed by the same disk sync in an embedded file are now recovered together: after a power loss, either all of them are there or none is. A file written by this version opens in v1.62.18 or later, but not in an older version.
