---
"@reddb-io/cli": patch
---

On restart, the server now loads counter fields, modes, aggregation rules and worker intervals from saved settings as well as from memory.

Replicas load counter settings from replacement databases and replayed configuration changes. Direct field registrations take precedence. Pending amounts stay pending on replicas. Background consolidation resumes after promotion when enabled.
