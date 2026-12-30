---
"@reddb-io/cli": patch
"@reddb-io/sdk": patch
---

Split the embedded Node addon (`reddb.node`) into dedicated per-platform optional npm packages (`@reddb-io/red-addon-<platform>`) separate from the CLI binary packages (`@reddb-io/red-<platform>`). This keeps every npm platform package well below the 95 MiB unpacked budget and avoids downloading `reddb.node` when installing `@reddb-io/cli`.
