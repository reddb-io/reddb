---
---

Internal server architecture refactor (Slice 3C-3B): drain `runtime.rs`, `runtime/write_gate.rs`, and `runtime/impl_replica_loop.rs` of all upward server-module references by moving `QueryEnvelopeMetadata` to `server::query_envelope`, inverting `WriteGate` ownership admission behind `runtime::ports::OwnershipAdmissionPort` (`cluster::ownership_gate`), and moving the gRPC replica sync loop to `grpc::replica_loop` behind `runtime::ports::run_replica_loop`. Tightens `UPWARD_SERVER_REF_ALLOWLIST` from 4 files down to the single composition-root bootstrap line in `runtime/impl_lifecycle.rs`.
