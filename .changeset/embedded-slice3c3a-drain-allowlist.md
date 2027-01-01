---
---

Internal server architecture refactor (Slice 3C-3A): eliminate all remaining upward server-module references from `storage/`, relocate server-only EC and gRPC runtime extensions out of `runtime/`, invert replica snapshot bootstrap and ASK side-effect forwarding behind `crate::runtime::ports`, and tighten the boundary ratchet allowlist from 12 files down to 4.
