---
"@reddb-io/cli": patch
---

With many tables under writes, a save that another one already did is left out, so the writers are not stopped again for nothing.
