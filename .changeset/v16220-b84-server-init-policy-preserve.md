---
"@reddb-io/cli": patch
---

Preserve active and persisted `B-84b` execution-admission analytics reserve policy and attached `B-84a` dashboard aggregate dedupe coordinator across `RedDBRuntime::configure_execution_admission` calls during `RedDBServer` initialization/reconfiguration, and classify RedWire `Query`/`QueryWithParams`/`QueryBinary`/`ExecutePrepared` and binary OLTP frames into `oltp` vs `analytics` execution-admission classes so OLTP writes and point reads use the reserved OLTP slots.
