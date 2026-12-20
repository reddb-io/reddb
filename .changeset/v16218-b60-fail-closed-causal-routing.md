---
"@reddb-io/cli": patch
---

Enforce fail-closed causal read-your-writes and bookmark routing in `reddb-client` (`B-60`):

- Reject `ReadConsistency::Causal` with `ErrorCode::ConsistencyUnsupported` on non-gRPC transports (`red://`, `reds://`, `http://`, `https://`, `ws://`, `wss://`) and direct non-gRPC `query_json` calls instead of polling unverified replica LSN metadata and silently executing unbookmarked SQL.
- Preserve server-verified `QueryCausal` enforcement across replica-to-primary fallbacks, handle stale topology when a replica begins re-bootstrapping, add explicit `CausalFallback` policy (`Primary` vs `FailClosed` on deadline expiry/unavailability), and avoid redundant retries on a lagging or unreachable primary while never auto-retrying ambiguous writes.
- Wire `query_with_params_and_options` through `Transport`, `GrpcClient`, `RemoteRouter::query_routed`, and `Reddb` so parameterized causal queries forward both parameters and bookmark tokens with full parity against `query_json`.
