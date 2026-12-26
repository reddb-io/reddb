---
"@reddb-io/cli": patch
---

On restart, the server now loads counter fields, modes, aggregation rules and worker intervals from saved settings as well as from memory.

When a replica switches to a replacement database, it drops obsolete saved fields and uses the replacement's settings and store for background consolidation. Fields registered directly at runtime keep their settings, including when a saved field has the same name.
