---
"@reddb-io/cli": patch
---

Wire `TransactionAdmissionGate` and `PreAuthAdmission` (`execution_admission.rs`) with a lock-free uncontended fast path across HTTP (`/query`, `/v1/query`, `/health`, `/metrics`, login/TLS), PGWire (startup handshake, autocommit queries, and deadlock-free explicit `BEGIN..COMMIT` transactions), and RedWire (handshake, queries, DML, and explicit transactions), export live `reddb_execution_admission_*` / `reddb_admission_*_admitted_total` `/metrics` counters, and add the independent `REDDB_DISABLE_EXECUTION_ADMISSION_GATE=1` rollback switch.
