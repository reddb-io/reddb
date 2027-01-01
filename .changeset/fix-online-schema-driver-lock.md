---
"@reddb-io/cli": patch
---

Serialize `OnlineSchemaChangeManager` control-plane mutations (`submit_job`, `request_cancel`, `step_once`) with a dedicated driver lock and prevent stale catalog events from resurrecting terminal or cancelling schema change jobs.
