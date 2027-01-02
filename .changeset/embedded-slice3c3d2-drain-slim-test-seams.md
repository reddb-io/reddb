---
---

Internal refactor: drain remaining server-only `#[cfg(test)]` upward references from slim embedded runtime/storage modules into `crates/reddb-server/src/server_unit_tests/` and expand the upward-reference boundary ratchet to cover both production and unit-test code across all slim files.
